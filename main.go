package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bramvdbogaerde/go-scp"
	"golang.org/x/crypto/ssh"
	"gopkg.in/yaml.v3"
)

type Server struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
}

type Config struct {
	Servers []Server `yaml:"servers"`
}

type transferResult struct {
	host string
	err  error
}

type progressTracker struct {
	totalBytes       int64
	totalServers     int64
	transferredBytes atomic.Int64
	completedServers atomic.Int64
	stop             chan struct{}
	stopped          chan struct{}
}

type progressReader struct {
	reader   io.Reader
	progress *progressTracker
}

func main() {
	if len(os.Args) != 3 {
		fmt.Println("使用法: go run main.go <ローカルのパス(ファイル/ディレクトリ)> <リモートの保存先パス>")
		os.Exit(1)
	}
	localPath := os.Args[1]
	remoteDestPath := os.Args[2]

	yamlFile, err := os.ReadFile("servers.yaml")
	if err != nil {
		log.Fatalf("YAMLファイルの読み込みに失敗しました: %v", err)
	}

	var config Config
	if err := yaml.Unmarshal(yamlFile, &config); err != nil {
		log.Fatalf("YAMLの解析に失敗しました: %v", err)
	}
	if len(config.Servers) == 0 {
		log.Fatalf("servers.yamlに転送先が設定されていません")
	}

	// ローカルパスがファイルかディレクトリか判定
	fileInfo, err := os.Stat(localPath)
	if err != nil {
		log.Fatalf("ローカルパスの情報を取得できません: %v", err)
	}
	isDir := fileInfo.IsDir()

	if isDir {
		remoteDestPath = path.Join(remoteDestPath, filepath.Base(localPath))
	}

	totalBytes, err := calculateTotalBytes(localPath, fileInfo)
	if err != nil {
		log.Fatalf("転送対象サイズの計算に失敗しました: %v", err)
	}
	progress := newProgressTracker(totalBytes*int64(len(config.Servers)), int64(len(config.Servers)))
	results := make(chan transferResult, len(config.Servers))
	var wg sync.WaitGroup

	fmt.Printf("%d台のサーバーへ並列転送を開始します\n", len(config.Servers))
	progress.start()
	for _, server := range config.Servers {
		wg.Add(1)
		go func(server Server) {
			defer wg.Done()
			results <- transferToServer(server, localPath, remoteDestPath, isDir, progress)
		}(server)
	}
	wg.Wait()
	progress.stopAndWait()
	close(results)

	failed := 0
	for result := range results {
		if result.err != nil {
			failed++
			fmt.Fprintf(os.Stderr, "[%s] への転送に失敗しました: %v\n", result.host, result.err)
		}
	}
	if failed > 0 {
		fmt.Fprintf(os.Stderr, "%d/%d台の転送に失敗しました\n", failed, len(config.Servers))
		os.Exit(1)
	}

	fmt.Println("すべての転送が成功しました")
}

func transferToServer(server Server, localPath, remoteDestPath string, isDir bool, progress *progressTracker) transferResult {
	result := transferResult{host: server.Host}
	defer progress.completeServer()

	client, err := createSSHClient(server)
	if err != nil {
		result.err = fmt.Errorf("SSH接続に失敗しました: %w", err)
		return result
	}
	defer client.Close()

	if isDir {
		err = transferDirectory(client, localPath, remoteDestPath, progress)
	} else {
		err = transferFile(client, localPath, remoteDestPath, progress)
	}
	if err != nil {
		result.err = err
	}
	return result
}

func calculateTotalBytes(localPath string, fileInfo os.FileInfo) (int64, error) {
	if !fileInfo.IsDir() {
		return fileInfo.Size(), nil
	}

	var total int64
	err := filepath.WalkDir(localPath, func(localCurrentPath string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

// transferDirectory: ディレクトリを再帰的に転送する
func transferDirectory(client *ssh.Client, localBasePath, remoteBasePath string, progress *progressTracker) error {
	scpClient, err := scp.NewClientBySSH(client)
	if err != nil {
		return fmt.Errorf("SCPクライアントの作成に失敗: %w", err)
	}

	// filepath.WalkDirでローカルディレクトリを再帰的に走査
	return filepath.WalkDir(localBasePath, func(localCurrentPath string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		// 基準パスからの相対パスを計算
		relativePath, err := filepath.Rel(localBasePath, localCurrentPath)
		if err != nil {
			return fmt.Errorf("相対パスの計算に失敗: %w", err)
		}

		// リモートのフルパスを組み立て (リモートは常に'/'区切りなのでpath.Join)
		remoteFullPath := path.Join(remoteBasePath, filepath.ToSlash(relativePath))

		if d.IsDir() {
			// ディレクトリならリモートに作成
			return createRemoteDir(client, remoteFullPath)
		} else {
			// ファイルならSCPで転送
			return copyLocalFile(&scpClient, localCurrentPath, remoteFullPath, progress)
		}
	})
}

// transferFile: 単一ファイルを転送する
func transferFile(client *ssh.Client, localPath, remotePath string, progress *progressTracker) error {
	scpClient, err := scp.NewClientBySSH(client)
	if err != nil {
		return fmt.Errorf("SCPクライアントの作成に失敗: %w", err)
	}

	// リモートパスにファイル名を結合
	remoteFilePath := path.Join(remotePath, filepath.Base(localPath))

	return copyLocalFile(&scpClient, localPath, remoteFilePath, progress)
}

func copyLocalFile(scpClient *scp.Client, localPath, remotePath string, progress *progressTracker) error {
	localFile, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("ローカルファイルを開けませんでした: %w", err)
	}

	fileInfo, err := localFile.Stat()
	if err != nil {
		localFile.Close()
		return fmt.Errorf("ローカルファイルの情報を取得できませんでした: %w", err)
	}

	err = scpClient.CopyPassThru(
		context.Background(),
		localFile,
		remotePath,
		"0644",
		fileInfo.Size(),
		func(reader io.Reader, _ int64) io.Reader {
			return &progressReader{reader: reader, progress: progress}
		},
	)
	closeErr := localFile.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return fmt.Errorf("ローカルファイルを閉じられませんでした: %w", closeErr)
	}
	return nil
}

// createRemoteDir: SSH経由でリモートにディレクトリを作成
func createRemoteDir(client *ssh.Client, remotePath string) error {
	session, err := client.NewSession()
	if err != nil {
		return err
	}
	defer session.Close()

	cmd := fmt.Sprintf(`mkdir -p "%s"`, remotePath)

	// session.RunではなくCombinedOutputを使い、エラー時の出力も取得する
	output, err := session.CombinedOutput(cmd)
	if err != nil {
		// サーバーからのエラーメッセージ(output)をエラー情報に含める
		return fmt.Errorf("リモートディレクトリの作成に失敗: %w, server_output: %s", err, string(output))
	}
	return nil
}

// createSSHClient: SSHクライアントを作成して返す
func createSSHClient(server Server) (*ssh.Client, error) {
	clientConfig := &ssh.ClientConfig{
		User:            server.User,
		Auth:            []ssh.AuthMethod{ssh.Password(server.Password)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         10 * time.Second,
	}
	addr := fmt.Sprintf("%s:%d", server.Host, server.Port)
	return ssh.Dial("tcp", addr, clientConfig)
}

func newProgressTracker(totalBytes, totalServers int64) *progressTracker {
	return &progressTracker{
		totalBytes:   totalBytes,
		totalServers: totalServers,
		stop:         make(chan struct{}),
		stopped:      make(chan struct{}),
	}
}

func (p *progressTracker) start() {
	go p.renderLoop()
}

func (p *progressTracker) stopAndWait() {
	close(p.stop)
	<-p.stopped
}

func (p *progressTracker) addBytes(n int64) {
	if n > 0 {
		p.transferredBytes.Add(n)
	}
}

func (p *progressTracker) completeServer() {
	p.completedServers.Add(1)
}

func (p *progressTracker) renderLoop() {
	defer close(p.stopped)

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	p.render()
	for {
		select {
		case <-ticker.C:
			p.render()
		case <-p.stop:
			p.render()
			fmt.Println()
			return
		}
	}
}

func (p *progressTracker) render() {
	const barWidth = 40

	transferredBytes := p.transferredBytes.Load()
	completedServers := p.completedServers.Load()
	ratio := p.ratio(transferredBytes, completedServers)
	filled := int(ratio * barWidth)
	if filled > barWidth {
		filled = barWidth
	}

	bar := strings.Repeat("=", filled) + strings.Repeat(" ", barWidth-filled)
	fmt.Printf(
		"\r進捗 [%s] %6.2f%% %s/%s servers %d/%d\x1b[K",
		bar,
		ratio*100,
		formatBytes(transferredBytes),
		formatBytes(p.totalBytes),
		completedServers,
		p.totalServers,
	)
}

func (p *progressTracker) ratio(transferredBytes, completedServers int64) float64 {
	if p.totalBytes > 0 {
		ratio := float64(transferredBytes) / float64(p.totalBytes)
		if ratio > 1 {
			return 1
		}
		return ratio
	}
	if p.totalServers > 0 {
		return float64(completedServers) / float64(p.totalServers)
	}
	return 1
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.reader.Read(b)
	p.progress.addBytes(int64(n))
	return n, err
}

func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}

	div := int64(unit)
	exp := 0
	for n >= div*unit && exp < len("KMGTPE")-1 {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

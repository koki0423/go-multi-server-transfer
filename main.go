package main

import (
	"context"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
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

	// ローカルパスがファイルかディレクトリか判定
	fileInfo, err := os.Stat(localPath)
	if err != nil {
		log.Fatalf("ローカルパスの情報を取得できません: %v", err)
	}
	isDir := fileInfo.IsDir()

	if isDir {
		remoteDestPath = path.Join(remoteDestPath, filepath.Base(localPath))
	}

	// 各サーバーへ転送
	for _, server := range config.Servers {
		fmt.Printf("--- [%s] への転送を開始します ---\n", server.Host)

		client, err := createSSHClient(server)
		if err != nil {
			log.Printf("[%s] SSH接続に失敗しました: %v\n", server.Host, err)
			continue // 次のサーバーへ
		}
		defer client.Close()

		if isDir {
			err = transferDirectory(client, localPath, remoteDestPath)
		} else {
			err = transferFile(client, localPath, remoteDestPath)
		}

		if err != nil {
			log.Printf("[%s] への転送に失敗しました: %v\n", server.Host, err)
		} else {
			fmt.Printf("[%s] への転送が成功しました！\n", server.Host)
		}
	}
}

// transferDirectory: ディレクトリを再帰的に転送する
func transferDirectory(client *ssh.Client, localBasePath, remoteBasePath string) error {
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
			fmt.Printf("  [DIR] %s -> %s\n", relativePath, remoteFullPath)
			return createRemoteDir(client, remoteFullPath)
		} else {
			// ファイルならSCPで転送
			fmt.Printf("  [FILE] %s -> %s\n", relativePath, remoteFullPath)
			localFile, err := os.Open(localCurrentPath)
			if err != nil {
				return err
			}
			defer localFile.Close()
			return scpClient.CopyFile(context.Background(), localFile, remoteFullPath, "0644")
		}
	})
}

// transferFile: 単一ファイルを転送する
func transferFile(client *ssh.Client, localPath, remotePath string) error {
	scpClient, err := scp.NewClientBySSH(client)
	if err != nil {
		return fmt.Errorf("SCPクライアントの作成に失敗: %w", err)
	}

	localFile, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("ローカルファイルを開けませんでした: %w", err)
	}
	defer localFile.Close()

	// リモートパスにファイル名を結合
	remoteFilePath := path.Join(remotePath, filepath.Base(localPath))

	return scpClient.CopyFile(context.Background(), localFile, remoteFilePath, "0644")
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

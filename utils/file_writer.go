package utils

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// FileWriter 文件写入器
type FileWriter struct {
	basePath string
	mu       sync.RWMutex
}

// NewFileWriter 创建新的文件写入器
func NewFileWriter(basePath string) *FileWriter {
	if err := os.MkdirAll(basePath, 0755); err != nil {
		fmt.Printf("创建目录失败: %v\n", err)
	}

	return &FileWriter{
		basePath: basePath,
	}
}

// WriteJSON 写入JSON文件
func (fw *FileWriter) WriteJSON(filename string, data interface{}) error {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	path := filepath.Join(fw.basePath, filename)

	jsonData, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return fmt.Errorf("序列化JSON失败: %v", err)
	}

	if err := os.WriteFile(path, jsonData, 0644); err != nil {
		return fmt.Errorf("写入文件失败: %v", err)
	}

	return nil
}

// ReadJSON 读取JSON文件
func (fw *FileWriter) ReadJSON(filename string, data interface{}) error {
	fw.mu.RLock()
	defer fw.mu.RUnlock()

	path := filepath.Join(fw.basePath, filename)

	fileData, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("读取文件失败: %v", err)
	}

	if err := json.Unmarshal(fileData, data); err != nil {
		return fmt.Errorf("解析JSON失败: %v", err)
	}

	return nil
}

// AppendLine 追加行到文件
func (fw *FileWriter) AppendLine(filename, line string) error {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	path := filepath.Join(fw.basePath, filename)

	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("打开文件失败: %v", err)
	}
	defer file.Close()

	if _, err := file.WriteString(line + "\n"); err != nil {
		return fmt.Errorf("写入文件失败: %v", err)
	}

	return nil
}

// ListFiles 列出目录中的文件
func (fw *FileWriter) ListFiles(pattern string) ([]string, error) {
	fw.mu.RLock()
	defer fw.mu.RUnlock()

	return filepath.Glob(filepath.Join(fw.basePath, pattern))
}

// Cleanup 清理目录
func (fw *FileWriter) Cleanup() error {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	return os.RemoveAll(fw.basePath)
}

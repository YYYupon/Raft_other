package raft

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"raftimplementation/utils"
)

// Storage 持久化存储
type Storage struct {
	basePath string
	logger   *utils.Logger
}

// NewStorage 创建新的存储
func NewStorage(basePath string, logger *utils.Logger) *Storage {
	// 确保目录存在
	if err := os.MkdirAll(basePath, 0755); err != nil {
		logger.Error("创建存储目录失败", "path", basePath, "error", err)
	}

	return &Storage{
		basePath: basePath,
		logger:   logger,
	}
}

// SaveState 保存状态
func (s *Storage) SaveState(data []byte) error {
	path := filepath.Join(s.basePath, "state.json")
	return os.WriteFile(path, data, 0644)
}

// LoadState 加载状态
func (s *Storage) LoadState() ([]byte, error) {
	path := filepath.Join(s.basePath, "state.json")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []byte("{}"), nil
		}
		return nil, err
	}
	return data, nil
}

// AppendLog 追加日志条目
func (s *Storage) AppendLog(entry LogEntry, index int) error {
	// 写入单独的日志文件
	logPath := filepath.Join(s.basePath, "log.jsonl")

	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	if _, err := file.Write(append(data, '\n')); err != nil {
		return err
	}

	// 同时更新索引文件
	return s.updateLogIndex(index, entry)
}

// updateLogIndex 更新日志索引
func (s *Storage) updateLogIndex(index int, entry LogEntry) error {
	// 读取当前索引
	indexPath := filepath.Join(s.basePath, "index.json")
	var indexMap map[int]int64

	data, err := os.ReadFile(indexPath)
	if err == nil {
		json.Unmarshal(data, &indexMap)
	}

	if indexMap == nil {
		indexMap = make(map[int]int64)
	}

	// 更新索引
	indexMap[index] = time.Now().UnixNano()

	// 保存索引
	data, err = json.Marshal(indexMap)
	if err != nil {
		return err
	}

	return os.WriteFile(indexPath, data, 0644)
}

// LoadLogs 加载所有日志
func (s *Storage) LoadLogs() ([]LogEntry, error) {
	logPath := filepath.Join(s.basePath, "log.jsonl")
	data, err := os.ReadFile(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return []LogEntry{}, nil
		}
		return nil, err
	}

	lines := strings.Split(string(data), "\n")
	entries := make([]LogEntry, 0, len(lines))

	for _, line := range lines {
		if line == "" {
			continue
		}

		var entry LogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			s.logger.Error("解析日志行失败", "line", line, "error", err)
			continue
		}
		entries = append(entries, entry)
	}

	return entries, nil
}

// Cleanup 清理存储
func (s *Storage) Cleanup() error {
	return os.RemoveAll(s.basePath)
}

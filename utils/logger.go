package utils

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// LogLevel 日志级别
type LogLevel int

const (
	DEBUG LogLevel = iota
	INFO
	WARN
	ERROR
)

// Logger 日志记录器
type Logger struct {
	name          string
	level         LogLevel
	file          *os.File
	mu            sync.Mutex
	filePath      string
	enableConsole bool
}

// NewLogger 创建新的日志记录器
func NewLogger(name, filePath string) *Logger {
	// 确保日志目录存在
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		log.Printf("创建日志目录失败: %v", err)
	}

	// 打开或创建日志文件
	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("打开日志文件失败: %v", err)
		file = os.Stdout
	}

	return &Logger{
		name:          name,
		level:         INFO,
		file:          file,
		filePath:      filePath,
		enableConsole: true,
	}
}

// SetLevel 设置日志级别
func (l *Logger) SetLevel(level LogLevel) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.level = level
}

// DisableConsole 禁用控制台输出
func (l *Logger) DisableConsole() {
	l.enableConsole = false
}

// EnableConsole 启用控制台输出
func (l *Logger) EnableConsole() {
	l.enableConsole = true
}

// log 记录日志
func (l *Logger) log(level LogLevel, format string, args ...interface{}) {
	if level < l.level {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// 获取当前时间
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")

	// 级别标签
	var levelTag string
	var colorCode string
	switch level {
	case DEBUG:
		levelTag = "DEBUG"
		colorCode = "\033[36m" // 青色
	case INFO:
		levelTag = "INFO"
		colorCode = "\033[32m" // 绿色
	case WARN:
		levelTag = "WARN"
		colorCode = "\033[33m" // 黄色
	case ERROR:
		levelTag = "ERROR"
		colorCode = "\033[31m" // 红色
	}

	// 格式化消息
	message := fmt.Sprintf(format, args...)
	logLine := fmt.Sprintf("%s [%-5s] %-10s: %s\n", timestamp, levelTag, l.name, message)

	// 写入文件
	if l.file != nil {
		l.file.WriteString(logLine)
	}

	// 输出到控制台（带颜色）
	if l.enableConsole {
		coloredLine := fmt.Sprintf("%s%s [%-5s] %-10s: %s\033[0m\n",
			colorCode, timestamp, levelTag, l.name, message)
		fmt.Print(coloredLine)
	}
}

// Debug 记录调试信息
func (l *Logger) Debug(format string, args ...interface{}) {
	l.log(DEBUG, format, args...)
}

// Info 记录信息
func (l *Logger) Info(format string, args ...interface{}) {
	l.log(INFO, format, args...)
}

// Warn 记录警告
func (l *Logger) Warn(format string, args ...interface{}) {
	l.log(WARN, format, args...)
}

// Error 记录错误
func (l *Logger) Error(format string, args ...interface{}) {
	l.log(ERROR, format, args...)
}

// Close 关闭日志文件
func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file != nil && l.file != os.Stdout {
		return l.file.Close()
	}
	return nil
}

// Rotate 轮转日志文件
func (l *Logger) Rotate() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file != nil && l.file != os.Stdout {
		l.file.Close()

		// 重命名旧日志文件
		backupPath := fmt.Sprintf("%s.%s", l.filePath, time.Now().Format("20060102_150405"))
		os.Rename(l.filePath, backupPath)

		// 创建新日志文件
		file, err := os.OpenFile(l.filePath, os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return err
		}
		l.file = file
	}

	return nil
}

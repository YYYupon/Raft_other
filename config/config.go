package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// Config 配置结构体
type Config struct {
	NodeCount          int            `json:"nodeCount"`
	ElectionTimeoutMin int            `json:"electionTimeoutMin"` // 最小选举超时（毫秒）
	ElectionTimeoutMax int            `json:"electionTimeoutMax"` // 最大选举超时（毫秒）
	HeartbeatInterval  int            `json:"heartbeatInterval"`  // 心跳间隔（毫秒）
	TotalLogEntries    int            `json:"totalLogEntries"`    // 总日志条目数
	NodeAddresses      map[int]string `json:"nodeAddresses"`      // 节点地址映射
	StoragePath        string         `json:"storagePath"`        // 存储路径
	EnablePersistence  bool           `json:"enablePersistence"`  // 启用持久化
	LogFile            string         `json:"logFile"`            // 日志文件
	RPCTimeout         int            `json:"rpcTimeout"`         // RPC超时（毫秒）
	MaxRetries         int            `json:"maxRetries"`         // 最大重试次数
}

// LoadConfig 从文件加载配置
func LoadConfig(filename string) (*Config, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %v", err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %v", err)
	}

	// 验证和设置默认值
	cfg.validateAndSetDefaults()

	// 确保存储目录存在
	if err := os.MkdirAll(cfg.StoragePath, 0755); err != nil {
		return nil, fmt.Errorf("创建存储目录失败: %v", err)
	}

	return &cfg, nil
}

// validateAndSetDefaults 验证并设置默认值
func (c *Config) validateAndSetDefaults() {
	if c.NodeCount <= 0 {
		c.NodeCount = 11
	}

	if c.ElectionTimeoutMin <= 0 {
		c.ElectionTimeoutMin = 150
	}

	if c.ElectionTimeoutMax <= 0 {
		c.ElectionTimeoutMax = 300
	}

	if c.ElectionTimeoutMin >= c.ElectionTimeoutMax {
		c.ElectionTimeoutMax = c.ElectionTimeoutMin + 150
	}

	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 50
	}

	if c.TotalLogEntries <= 0 {
		c.TotalLogEntries = 1000
	}

	if c.StoragePath == "" {
		c.StoragePath = "./data"
	}

	if c.LogFile == "" {
		c.LogFile = "./logs/raft.log"
	}

	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 2000
	}

	if c.MaxRetries <= 0 {
		c.MaxRetries = 3
	}

	// 初始化节点地址
	if c.NodeAddresses == nil {
		c.NodeAddresses = make(map[int]string)
	}

	// 填充缺失的地址
	for i := 0; i < c.NodeCount; i++ {
		if _, exists := c.NodeAddresses[i]; !exists {
			c.NodeAddresses[i] = fmt.Sprintf("localhost:%d", 9000+i)
		}
	}
}

// GetNodeAddress 获取节点地址
func (c *Config) GetNodeAddress(nodeID int) string {
	if addr, exists := c.NodeAddresses[nodeID]; exists {
		return addr
	}
	return fmt.Sprintf("localhost:%d", 9000+nodeID)
}

// PrintConfig 打印配置信息
func (c *Config) PrintConfig() {
	fmt.Printf("节点数量: %d\n", c.NodeCount)
	fmt.Printf("选举超时: %d-%d ms\n", c.ElectionTimeoutMin, c.ElectionTimeoutMax)
	fmt.Printf("心跳间隔: %d ms\n", c.HeartbeatInterval)
	fmt.Printf("日志条目: %d\n", c.TotalLogEntries)
	fmt.Printf("存储路径: %s\n", c.StoragePath)
	fmt.Printf("持久化: %v\n", c.EnablePersistence)
	fmt.Printf("RPC超时: %d ms\n", c.RPCTimeout)
	fmt.Printf("节点地址:\n")
	for i := 0; i < c.NodeCount; i++ {
		fmt.Printf("  节点 %d: %s\n", i, c.GetNodeAddress(i))
	}
	fmt.Println()
}

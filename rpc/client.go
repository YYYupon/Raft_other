package rpc

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// RPCClient RPC客户端
type RPCClient struct {
	address string
	client  *rpc.Client
	mu      sync.RWMutex
}

// NewRPCClient 创建新的RPC客户端
func NewRPCClient(address string) (*RPCClient, error) {
	return &RPCClient{
		address: address,
	}, nil
}

// Call 调用RPC方法
func (c *RPCClient) Call(method string, args interface{}, reply interface{}, timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 连接服务器
	if c.client == nil {
		conn, err := net.DialTimeout("tcp", c.address, timeout)
		if err != nil {
			return fmt.Errorf("连接失败: %v", err)
		}
		c.client = rpc.NewClient(conn)
	}

	// 设置调用超时
	done := make(chan error, 1)
	go func() {
		done <- c.client.Call(method, args, reply)
	}()

	select {
	case err := <-done:
		if err != nil {
			c.client.Close()
			c.client = nil
		}
		return err
	case <-time.After(timeout):
		if c.client != nil {
			c.client.Close()
			c.client = nil
		}
		return fmt.Errorf("RPC调用超时")
	}
}

// Close 关闭客户端
func (c *RPCClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

// IsConnected 检查是否连接
func (c *RPCClient) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.client != nil
}

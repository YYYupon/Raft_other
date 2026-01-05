package rpc

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"
)

// RPCServer RPC服务器
type RPCServer struct {
	address  string
	server   *rpc.Server
	listener net.Listener
	running  bool
	mu       sync.RWMutex
}

// NewRPCServer 创建新的RPC服务器
func NewRPCServer(address string) *RPCServer {
	return &RPCServer{
		address: address,
		server:  rpc.NewServer(),
		running: false,
	}
}

// Start 启动RPC服务器
func (s *RPCServer) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.running {
		return fmt.Errorf("服务器已在运行")
	}

	listener, err := net.Listen("tcp", s.address)
	if err != nil {
		return fmt.Errorf("监听失败: %v", err)
	}

	s.listener = listener
	s.running = true

	go s.acceptConnections()
	return nil
}

// acceptConnections 接受连接
func (s *RPCServer) acceptConnections() {
	for {
		s.mu.RLock()
		if !s.running {
			s.mu.RUnlock()
			return
		}
		s.mu.RUnlock()

		conn, err := s.listener.Accept()
		if err != nil {
			s.mu.RLock()
			if s.running {
				fmt.Printf("接受连接失败: %v\n", err)
			}
			s.mu.RUnlock()
			continue
		}

		go s.server.ServeConn(conn)
	}
}

// Register 注册RPC服务
func (s *RPCServer) Register(name string, rcvr interface{}) error {
	return s.server.RegisterName(name, rcvr)
}

// Stop 停止RPC服务器
func (s *RPCServer) Stop() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.running {
		return nil
	}

	s.running = false
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}

// GetAddress 获取服务器地址
func (s *RPCServer) GetAddress() string {
	return s.address
}

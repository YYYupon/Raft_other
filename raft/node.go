package raft

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"raftimplementation/config"
	"raftimplementation/rpc"
	"raftimplementation/utils"
)

// NodeState 节点状态
type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

// Node Raft节点
type Node struct {
	id     int
	config *config.Config
	ctx    context.Context
	cancel context.CancelFunc
	logger *utils.Logger

	// 持久化状态
	currentTerm int64
	votedFor    int
	log         []LogEntry
	logMu       sync.RWMutex

	// 易失性状态
	state       NodeState
	stateMu     sync.RWMutex
	commitIndex int64
	lastApplied int64
	applyCond   *sync.Cond
	applyMu     sync.Mutex

	// Leader状态
	nextIndex   map[int]int
	matchIndex  map[int]int
	replicateMu sync.Mutex
	isLeader    atomic.Bool
	leaderID    int
	leaderMu    sync.RWMutex

	// 选举状态
	electionTimeout   time.Duration
	electionTimer     *time.Timer
	electionTimerMu   sync.Mutex
	electionResetChan chan bool

	// RPC客户端
	rpcClients map[int]*rpc.RPCClient
	clientsMu  sync.RWMutex

	// 状态机
	stateMachine StateMachine

	// 存储
	storage *Storage

	// RPC服务器
	rpcServer *rpc.RPCServer

	// 停止通道
	stopChan chan struct{}
	wg       sync.WaitGroup

	// 统计
	votesReceived int64
	votesMu       sync.Mutex
}

// LogEntry 日志条目
type LogEntry struct {
	Term    int
	Index   int
	Command string
}

// NewNode 创建新节点
func NewNode(ctx context.Context, id int, cfg *config.Config) *Node {
	nodeCtx, cancel := context.WithCancel(ctx)

	n := &Node{
		id:                id,
		config:            cfg,
		ctx:               nodeCtx,
		cancel:            cancel,
		logger:            utils.NewLogger(fmt.Sprintf("node-%d", id), cfg.LogFile),
		currentTerm:       0,
		votedFor:          -1,
		log:               make([]LogEntry, 0),
		commitIndex:       -1,
		lastApplied:       -1,
		nextIndex:         make(map[int]int),
		matchIndex:        make(map[int]int),
		rpcClients:        make(map[int]*rpc.RPCClient),
		electionTimeout:   time.Duration(rand.Intn(cfg.ElectionTimeoutMax-cfg.ElectionTimeoutMin)+cfg.ElectionTimeoutMin) * time.Millisecond,
		electionResetChan: make(chan bool, 1),
		stopChan:          make(chan struct{}),
		leaderID:          -1,
	}

	n.applyCond = sync.NewCond(&n.applyMu)

	// 初始化存储
	storagePath := filepath.Join(cfg.StoragePath, fmt.Sprintf("node-%d", id))
	n.storage = NewStorage(storagePath, n.logger)

	// 初始化状态机
	n.stateMachine = NewStateMachine(id)

	// 初始化RPC服务器
	address := cfg.GetNodeAddress(id)
	n.rpcServer = rpc.NewRPCServer(address)
	n.rpcServer.Register("Raft", n)

	// 添加初始日志条目（空操作）
	n.log = append(n.log, LogEntry{
		Term:    0,
		Index:   0,
		Command: "noop",
	})

	return n
}

// CurrentTerm 获取当前任期
func (n *Node) CurrentTerm() int64 {
	return atomic.LoadInt64(&n.currentTerm)
}

// IsLeader 检查是否为Leader
func (n *Node) IsLeader() bool {
	return n.isLeader.Load()
}

// LogLength 获取日志长度
func (n *Node) LogLength() int {
	n.logMu.RLock()
	defer n.logMu.RUnlock()
	return len(n.log)
}

// ID 返回节点ID
func (n *Node) ID() int {
	return n.id
}

// Start 启动节点
func (n *Node) Start() error {
	n.logger.Info("启动节点: address=%s", n.config.GetNodeAddress(n.id))

	// 从存储恢复状态
	if err := n.recoverFromStorage(); err != nil {
		n.logger.Error("从存储恢复状态失败: error=%v", err)
	}

	// 验证和修复日志一致性
	n.recoverLogConsistency()

	// 额外的状态验证
	n.validateState()

	// 启动RPC服务器
	if err := n.rpcServer.Start(); err != nil {
		return fmt.Errorf("启动RPC服务器失败: %v", err)
	}

	// 启动状态机应用器
	n.wg.Add(1)
	go n.applyCommittedEntries()

	// 启动选举定时器
	n.wg.Add(1)
	go n.electionTimerLoop()

	// 启动心跳循环
	n.wg.Add(1)
	go n.heartbeatLoop()

	n.logger.Info("节点启动成功: logLength=%d, currentTerm=%d, commitIndex=%d, lastApplied=%d",
		len(n.log), n.CurrentTerm(), atomic.LoadInt64(&n.commitIndex), atomic.LoadInt64(&n.lastApplied))
	return nil
}

// validateState 验证节点状态
func (n *Node) validateState() {
	n.logMu.RLock()
	logLength := len(n.log)
	n.logMu.RUnlock()

	commitIndex := atomic.LoadInt64(&n.commitIndex)
	lastApplied := atomic.LoadInt64(&n.lastApplied)

	// 确保提交索引不超出日志范围
	if commitIndex >= int64(logLength) {
		if logLength > 0 {
			atomic.StoreInt64(&n.commitIndex, int64(logLength)-1)
			n.logger.Warn("修复提交索引超出日志范围",
				"oldCommitIndex", commitIndex,
				"newCommitIndex", logLength-1)
		} else {
			atomic.StoreInt64(&n.commitIndex, -1)
			n.logger.Warn("修复提交索引，日志为空",
				"oldCommitIndex", commitIndex,
				"newCommitIndex", -1)
		}
	}

	// 确保最后应用索引不超出日志范围
	if lastApplied >= int64(logLength) {
		if logLength > 0 {
			atomic.StoreInt64(&n.lastApplied, int64(logLength)-1)
			n.logger.Warn("修复最后应用索引超出日志范围",
				"oldLastApplied", lastApplied,
				"newLastApplied", logLength-1)
		} else {
			atomic.StoreInt64(&n.lastApplied, -1)
			n.logger.Warn("修复最后应用索引，日志为空",
				"oldLastApplied", lastApplied,
				"newLastApplied", -1)
		}
	}

	// 确保最后应用索引不大于提交索引
	if lastApplied > atomic.LoadInt64(&n.commitIndex) {
		atomic.StoreInt64(&n.lastApplied, atomic.LoadInt64(&n.commitIndex))
		n.logger.Warn("修复最后应用索引大于提交索引",
			"oldLastApplied", lastApplied,
			"newLastApplied", atomic.LoadInt64(&n.commitIndex))
	}
}

// Stop 停止节点
func (n *Node) Stop() {
	n.logger.Info("正在停止节点")
	close(n.stopChan)
	n.cancel()

	// 停止选举定时器
	n.electionTimerMu.Lock()
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	n.electionTimerMu.Unlock()

	// 停止RPC服务器
	if n.rpcServer != nil {
		n.rpcServer.Stop()
	}

	// 关闭RPC客户端
	n.closeAllClients()

	// 等待goroutine结束
	n.wg.Wait()

	// 持久化状态
	if err := n.persistState(); err != nil {
		n.logger.Error("持久化状态失败: error=%v", err)
	}

	n.logger.Info("节点已停止")
}

// 恢复日志一致性
func (n *Node) recoverLogConsistency() {
	n.logMu.Lock()
	defer n.logMu.Unlock()

	// 如果日志为空，添加初始条目
	if len(n.log) == 0 {
		n.log = append(n.log, LogEntry{
			Term:    0,
			Index:   0,
			Command: "noop",
		})
		n.logger.Warn("日志为空，添加初始条目")
	}

	// 重建日志索引
	for i := 0; i < len(n.log); i++ {
		n.log[i].Index = i
	}

	// 确保提交索引和最后应用索引在有效范围内
	logLength := int64(len(n.log) - 1) // 最后一个索引

	if atomic.LoadInt64(&n.commitIndex) > logLength {
		atomic.StoreInt64(&n.commitIndex, logLength)
	}

	if atomic.LoadInt64(&n.lastApplied) > logLength {
		atomic.StoreInt64(&n.lastApplied, logLength)
	}

	// 确保提交索引不小于最后应用索引
	if atomic.LoadInt64(&n.commitIndex) < atomic.LoadInt64(&n.lastApplied) {
		atomic.StoreInt64(&n.commitIndex, atomic.LoadInt64(&n.lastApplied))
	}

	n.logger.Info("日志一致性恢复完成",
		"logLength", len(n.log),
		"commitIndex", atomic.LoadInt64(&n.commitIndex),
		"lastApplied", atomic.LoadInt64(&n.lastApplied))
}

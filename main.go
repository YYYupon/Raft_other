package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"raftimplementation/config"
	"raftimplementation/raft"
	"raftimplementation/utils"
)

var (
	totalProposed int64
	// 移除未使用的 totalApplied
)

func main() {
	// 解析命令行参数
	configFile := flag.String("config", "config/nodes.json", "配置文件路径")
	nodeID := flag.Int("id", -1, "节点ID (如果为-1，则启动所有节点)")
	timeout := flag.Int("timeout", 300, "运行超时时间（秒）")
	flag.Parse()

	// 加
	cfg, err := config.LoadConfig(*configFile)
	if err != nil {
		fmt.Printf("加载配置文件失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("======================================")
	fmt.Println("     Raft分布式共识协议实现")
	fmt.Println("======================================")
	cfg.PrintConfig()

	// 创建上下文（带超时）
	var ctx context.Context
	var cancel context.CancelFunc

	if *timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), time.Duration(*timeout)*time.Second)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()

	// 设置信号处理
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-signalChan
		fmt.Printf("\n收到信号 %v，正在"+"停止...\n", sig)
		cancel()
	}()

	// 创建节点
	var nodes []*raft.Node
	var nodesMu sync.Mutex

	if *nodeID >= 0 && *nodeID < cfg.NodeCount {
		// 启动单个节点
		fmt.Printf("启动节点 %d\n", *nodeID)
		node := raft.NewNode(ctx, *nodeID, cfg)
		if err := node.Start(); err != nil {
			fmt.Printf("启动节点 %d 失败: %v\n", *nodeID, err)
			os.Exit(1)
		}
		nodes = append(nodes, node)
	} else {
		// 启动所有节点
		fmt.Printf("启动所有 %d 个节点\n", cfg.NodeCount)
		var wg sync.WaitGroup
		for i := 0; i < cfg.NodeCount; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				fmt.Printf("启动节点 %d\n", id)
				node := raft.NewNode(ctx, id, cfg)
				if err := node.Start(); err != nil {
					fmt.Printf("启动节点 %d 失败: %v\n", id, err)
					return
				}
				nodesMu.Lock()
				nodes = append(nodes, node)
				nodesMu.Unlock()
				fmt.Printf("节点 %d 启动成功\n", id)
			}(i)
			time.Sleep(100 * time.Millisecond) // 错开启动时间
		}
		wg.Wait()
	}

	fmt.Printf("\n所有节点启动完成，等待选举...\n")
	time.Sleep(2 * time.Second)

	// 监控节点状态
	monitorCtx, monitorCancel := context.WithCancel(context.Background())
	defer monitorCancel()
	go monitorNodes(monitorCtx, nodes)

	// 模拟客户端请求
	if *nodeID == -1 || *nodeID == 0 {
		go simulateClientRequests(ctx, nodes, cfg, cancel)
	}

	// 等待上下文结束
	<-ctx.Done()

	// 停止所有节点
	fmt.Println("\n正在停止所有节点...")
	var stopWg sync.WaitGroup
	for _, node := range nodes {
		if node != nil {
			stopWg.Add(1)
			go func(n *raft.Node) {
				defer stopWg.Done()
				n.Stop()
			}(node)
		}
	}
	stopWg.Wait()

	// 输出最终统计
	printFinalStatistics(nodes)

	fmt.Println("程序退出")
}

// 模拟客户端请求
func simulateClientRequests(ctx context.Context, nodes []*raft.Node, cfg *config.Config, cancel context.CancelFunc) {
	logger := utils.NewLogger("client", cfg.LogFile)
	logger.Info("开始模拟客户端请求")

	// 等待选举完成
	logger.Info("等待Leader选举完成...")
	time.Sleep(3 * time.Second)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	requestCount := 0
	lastLeaderID := -1
	startTime := time.Now()

	for {
		select {
		case <-ctx.Done():
			logger.Info("客户端请求被取消")
			return
		case <-ticker.C:
			if requestCount >= cfg.TotalLogEntries {
				logger.Info("已达到目标日志条目数", "count", cfg.TotalLogEntries)
				atomic.StoreInt64(&totalProposed, int64(requestCount))

				// 等待一段时间让所有日志被应用
				logger.Info("等待5秒让所有日志被应用...")
				time.Sleep(5 * time.Second)

				// 检查一致性
				checkConsistency(nodes, logger)

				// 触发停止
				if cancel != nil {
					logger.Info("触发程序停止")
					cancel()
				}
				return
			}

			// 查找Leader
			var leader *raft.Node
			for _, node := range nodes {
				if node != nil && node.IsLeader() {
					leader = node
					break
				}
			}

			if leader == nil {
				if requestCount%10 == 0 {
					logger.Warn("未找到Leader，等待选举...")
				}
				time.Sleep(500 * time.Millisecond)
				continue
			}

			// Leader变化时记录
			if lastLeaderID != leader.ID() {
				logger.Info("检测到新Leader", "leaderID", leader.ID())
				lastLeaderID = leader.ID()
			}

			// 生成随机命令
			command := utils.GenerateRandomCommand()

			// 提交命令
			if err := leader.Propose(command); err != nil {
				logger.Error("提交命令失败", "command", command, "error", err)
			} else {
				requestCount++
				atomic.StoreInt64(&totalProposed, int64(requestCount))

				if requestCount%100 == 0 {
					logger.Info("请求进度",
						"proposed", requestCount,
						"target", cfg.TotalLogEntries,
						"leader", leader.ID(),
						"elapsed", time.Since(startTime).Seconds())
				}
			}
		}
	}
}

// 检查一致性 - 修正未使用的变量
func checkConsistency(nodes []*raft.Node, logger *utils.Logger) {
	logger.Info("开始检查节点一致性...")

	// 移除未使用的 values 变量，只使用 logLengths
	logLengths := make(map[int]int)

	for _, node := range nodes {
		if node != nil {
			logLengths[node.ID()] = node.LogLength()
		}
	}

	// 检查日志长度一致性
	allSame := true
	var firstLength int
	var firstNodeID int
	for i, length := range logLengths {
		if firstLength == 0 {
			firstLength = length
			firstNodeID = i
		} else if length != firstLength {
			allSame = false
			logger.Warn("日志长度不一致",
				"node1", firstNodeID, "length1", firstLength,
				"node2", i, "length2", length)
			break
		}
	}

	if allSame {
		logger.Info("✅ 所有节点日志长度一致", "length", firstLength, "nodeCount", len(logLengths))
	} else {
		logger.Error("❌ 节点日志长度不一致", "lengths", logLengths)
	}

	// 记录每个节点的日志长度用于调试
	logger.Info("各节点日志长度", "lengths", logLengths)
}

// 监控节点状态
func monitorNodes(ctx context.Context, nodes []*raft.Node) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fmt.Println("\n=== 节点状态监控 ===")
			leaderCount := 0
			var leaderID int = -1
			for _, node := range nodes {
				if node != nil {
					state := "Follower"
					if node.IsLeader() {
						state = "Leader"
						leaderCount++
						leaderID = node.ID()
					}
					fmt.Printf("节点 %d: %s, Term: %d, 日志长度: %d\n",
						node.ID(), state, node.CurrentTerm(), node.LogLength())
				}
			}

			if leaderCount > 1 {
				fmt.Printf("⚠️  警告: 检测到 %d 个Leader！\n", leaderCount)
			} else if leaderCount == 1 {
				fmt.Printf("✅ 正常: 节点 %d 是Leader\n", leaderID)
			} else {
				fmt.Println("⚠️  警告: 没有Leader")
			}
			fmt.Println("===================")
		}
	}
}

// 打印最终统计
func printFinalStatistics(nodes []*raft.Node) {
	fmt.Println("\n======================================")
	fmt.Println("            最终统计信息")
	fmt.Println("======================================")

	proposed := atomic.LoadInt64(&totalProposed)
	fmt.Printf("总提交命令数: %d\n", proposed)

	// 统计每个节点的信息
	totalNodes := 0
	activeNodes := 0
	maxLogLength := 0
	minLogLength := int(^uint(0) >> 1) // 最大整数

	for _, node := range nodes {
		if node != nil {
			totalNodes++
			logLength := node.LogLength()
			activeNodes++

			if logLength > maxLogLength {
				maxLogLength = logLength
			}
			if logLength < minLogLength {
				minLogLength = logLength
			}

			leaderStatus := "Follower"
			if node.IsLeader() {
				leaderStatus = "Leader"
			}

			fmt.Printf("节点 %d: %s, 日志长度: %d\n",
				node.ID(), leaderStatus, logLength)
		}
	}

	fmt.Println("--------------------------------------")
	fmt.Printf("总节点数: %d\n", totalNodes)
	fmt.Printf("活跃节点: %d\n", activeNodes)
	fmt.Printf("最长日志: %d\n", maxLogLength)
	fmt.Printf("最短日志: %d\n", minLogLength)

	if maxLogLength == minLogLength {
		fmt.Println("✅ 所有节点日志长度一致")
	} else {
		fmt.Printf("⚠️  节点日志长度不一致 (差值: %d)\n", maxLogLength-minLogLength)
	}

	fmt.Println("======================================")
}

package raft

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// StateMachine 状态机接口
type StateMachine interface {
	Apply(command string) (string, error)
	GetValue() int
	Reset()
	GetLog() []string
}

// ArithmeticStateMachine 算术运算状态机
type ArithmeticStateMachine struct {
	id    int
	value int
	mu    sync.RWMutex
	log   []string // 执行历史
}

// NewStateMachine 创建新的状态机
func NewStateMachine(id int) StateMachine {
	return &ArithmeticStateMachine{
		id:    id,
		value: id * 100, // 每个节点的初始值不同
		log:   make([]string, 0),
	}
}

// Apply 应用命令
func (sm *ArithmeticStateMachine) Apply(command string) (string, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 记录命令
	sm.log = append(sm.log, fmt.Sprintf("执行前: %d, 命令: %s", sm.value, command))

	// 解析并执行命令
	parts := strings.Fields(command)
	if len(parts) < 2 {
		return "", fmt.Errorf("无效命令: %s", command)
	}

	switch parts[0] {
	case "set":
		// 修改：set命令只需要一个值参数
		if len(parts) != 2 {
			return "", fmt.Errorf("set命令格式错误: %s (需要1个参数)", command)
		}
		value, err := strconv.Atoi(parts[1])
		if err != nil {
			return "", fmt.Errorf("无效的数字: %s", parts[1])
		}
		sm.value = value

	case "add":
		if len(parts) != 2 {
			return "", fmt.Errorf("add命令格式错误: %s (需要1个参数)", command)
		}
		operand, err := strconv.Atoi(parts[1])
		if err != nil {
			return "", fmt.Errorf("无效的数字: %s", parts[1])
		}
		sm.value += operand

	case "sub":
		if len(parts) != 2 {
			return "", fmt.Errorf("sub命令格式错误: %s (需要1个参数)", command)
		}
		operand, err := strconv.Atoi(parts[1])
		if err != nil {
			return "", fmt.Errorf("无效的数字: %s", parts[1])
		}
		sm.value -= operand

	case "mul":
		if len(parts) != 2 {
			return "", fmt.Errorf("mul命令格式错误: %s (需要1个参数)", command)
		}
		operand, err := strconv.Atoi(parts[1])
		if err != nil {
			return "", fmt.Errorf("无效的数字: %s", parts[1])
		}
		sm.value *= operand

	case "div":
		if len(parts) != 2 {
			return "", fmt.Errorf("div命令格式错误: %s (需要1个参数)", command)
		}
		operand, err := strconv.Atoi(parts[1])
		if err != nil || operand == 0 {
			return "", fmt.Errorf("无效的除数: %s", parts[1])
		}
		sm.value /= operand

	case "mod":
		if len(parts) != 2 {
			return "", fmt.Errorf("mod命令格式错误: %s (需要1个参数)", command)
		}
		operand, err := strconv.Atoi(parts[1])
		if err != nil || operand == 0 {
			return "", fmt.Errorf("无效的模数: %s", parts[1])
		}
		sm.value %= operand

	default:
		return "", fmt.Errorf("未知命令: %s", parts[0])
	}

	// 记录执行结果
	sm.log = append(sm.log, fmt.Sprintf("执行后: %d", sm.value))

	return fmt.Sprintf("%d", sm.value), nil
}

// GetValue 获取当前值
func (sm *ArithmeticStateMachine) GetValue() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.value
}

// Reset 重置状态机
func (sm *ArithmeticStateMachine) Reset() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.value = sm.id * 100
	sm.log = make([]string, 0)
}

// GetLog 获取执行历史
func (sm *ArithmeticStateMachine) GetLog() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.log
}

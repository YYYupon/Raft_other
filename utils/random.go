package utils

import (
	"fmt"
	"math/rand"
	"time"
)

// 初始化随机数生成器
func init() {
	rand.Seed(time.Now().UnixNano())
}

// 命令类型
var commandTypes = []string{"add", "sub", "mul", "div", "mod", "set"}

// GenerateRandomCommand 生成随机命令
func GenerateRandomCommand() string {
	cmdType := commandTypes[rand.Intn(len(commandTypes))]

	switch cmdType {
	case "add", "sub", "mul", "div", "mod":
		// 生成1-100之间的随机数
		operand := rand.Intn(100) + 1
		return fmt.Sprintf("%s %d", cmdType, operand)

	case "set":
		// 修改：set命令只需要一个值参数
		value := rand.Intn(1000)
		return fmt.Sprintf("%s %d", cmdType, value)

	default:
		return "add 1"
	}
}

// GenerateRandomTimeout 生成随机超时时间
func GenerateRandomTimeout(min, max int) time.Duration {
	return time.Duration(rand.Intn(max-min)+min) * time.Millisecond
}

// RandomInt 生成指定范围内的随机整数
func RandomInt(min, max int) int {
	return rand.Intn(max-min) + min
}

// RandomFloat 生成随机浮点数
func RandomFloat(min, max float64) float64 {
	return min + rand.Float64()*(max-min)
}

// RandomChoice 从切片中随机选择一个元素
func RandomChoice[T any](items []T) T {
	return items[rand.Intn(len(items))]
}

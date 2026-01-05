@echo off
chcp 65001 > nul
echo.
echo ════════════════════════════════════════════════════
echo         Raft分布式共识协议实现 - Windows启动脚本
echo ════════════════════════════════════════════════════
echo.

REM 清理旧的日志和数据
echo 清理旧数据...
if exist logs rmdir /s /q logs 2>nul
if exist data rmdir /s /q data 2>nul

REM 创建目录
echo 创建目录...
mkdir logs 2>nul
mkdir data 2>nul

REM 编译程序
echo 编译程序...
go build -o raft.exe

if errorlevel 1 (
    echo ❌ 编译失败！
    pause
    exit /b 1
)

echo.
echo ════════════════════════════════════════════════════
echo        启动Raft集群（11个节点）
echo ════════════════════════════════════════════════════
echo.
echo 节点配置：
echo • 节点数量：11个
echo • 端口范围：9000-9010
echo • 日志条目：1000条
echo • 启用持久化存储
echo • 使用RPC通信
echo.
echo 重要说明：
echo 1. 每个节点将运行在自己的goroutine中
echo 2. Leader将通过选举产生
echo 3. 日志将通过RPC复制到所有节点
echo 4. 每个节点都有本地状态机
echo 5. 按Ctrl+C停止程序
echo.

REM 启动程序
echo 正在启动Raft集群...
raft.exe

echo.
echo ════════════════════════════════════════════════════
echo        程序已退出
echo ════════════════════════════════════════════════════
echo 日志文件保存在 logs/ 目录
echo 持久化数据保存在 data/ 目录
pause
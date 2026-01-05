@echo off
chcp 65001 > nul
echo.
echo ════════════════════════════════════════════════════
echo     Raft with RPC Implementation - 启动脚本
echo ════════════════════════════════════════════════════
echo.

:: 清理旧的日志和数据
echo 清理旧数据...
if exist logs rmdir /s /q logs 2>nul
if exist data rmdir /s /q data 2>nul

:: 创建目录
echo 创建目录...
mkdir logs 2>nul
mkdir data 2>nul

:: 编译
echo 编译程序...
go build -o raft_rpc.exe

if errorlevel 1 (
    echo ❌ 编译失败！
    pause
    exit /b 1
)

echo.
echo ════════════════════════════════════════════════════
echo     正在启动Raft集群（带RPC）...
echo     配置: 11个节点，端口9000-9010
echo ════════════════════════════════════════════════════
echo.
echo 重要信息:
echo • 节点将使用RPC进行真正的选举
echo • Leader将通过RPC复制日志到所有节点
echo • 每个节点都会处理并应用日志命令
echo • 运行时间会比之前版本长（因为RPC通信）
echo • 按Ctrl+C停止程序
echo.

raft_rpc.exe

echo.
echo ════════════════════════════════════════════════════
echo     程序已退出
echo ════════════════════════════════════════════════════
echo RPC日志保存在 logs/ 目录
echo 持久化数据保存在 data/ 目录
pause
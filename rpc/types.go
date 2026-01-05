package rpc

// RequestVoteArgs 请求投票参数
type RequestVoteArgs struct {
	Term         int // 候选人任期
	CandidateID  int // 候选人ID
	LastLogIndex int // 最后日志索引
	LastLogTerm  int // 最后日志任期
}

// RequestVoteReply 请求投票响应
type RequestVoteReply struct {
	Term        int  // 当前任期
	VoteGranted bool // 是否授予投票
}

// AppendEntriesArgs 追加条目参数
type AppendEntriesArgs struct {
	Term         int      // Leader任期
	LeaderID     int      // Leader ID
	PrevLogIndex int      // 前一条日志索引
	PrevLogTerm  int      // 前一条日志任期
	Entries      []string // 日志条目
	LeaderCommit int      // Leader提交索引
}

// AppendEntriesReply 追加条目响应
type AppendEntriesReply struct {
	Term    int  // 当前任期
	Success bool // 是否成功
}

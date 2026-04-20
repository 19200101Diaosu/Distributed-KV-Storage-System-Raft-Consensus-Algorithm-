#pragma once
#include <string>
#include <vector>

enum State{
	FOLLOWER, CANDIDATE, LEADER
};

struct LogEntry{
	int index;
	int term;
	std::string cmd;
};

struct RequestVoteArgs{
	int term;
	int candidateId;
	int lastLogIndex;
	int lastLogTerm;
};

struct RequestVoteReply{
	int term;
	bool voteGranted;
};

struct AppendEntriesArgs{
	int term;
	int leaderId;
	int prevLogIndex;
	int prevLogTerm;
	std::vector<LogEntry> entries;
	int leaderCommit;
};

struct AppendEntriesReply{
	int term;
	bool success;
};
#pragma once
#include "common.h"
#include <map>
#include <string>
#include <mutex>

class RaftNode{
public:
	int id;
	int currentTerm;
	int votedFor;
	State state;
	
	std::vector<LogEntry> logs;
	std::map<std::string,std::string> kvStore;
	
	int commitIndex;
	int lastApplied;
	
	std::map<int,int> nextIndex;
	std::map<int,int> matchIndex;
	
	int electionTimeout;
	int heartbeatTimer;
	bool running;
	
	std::mutex mtx;
	
public:
	RaftNode(int id);
	void start();
	void loop();
	void becomeFollower(int term);
	void becomeCandidate();
	void becomeLeader();
	void election();
	void heartbeat();
	void applyLog(int index);
	
	RequestVoteReply handleVote(RequestVoteArgs args);
	AppendEntriesReply handleAppend(AppendEntriesArgs args);
	
	bool setKV(std::string key,std::string val);
	std::string getKV(std::string key);
};
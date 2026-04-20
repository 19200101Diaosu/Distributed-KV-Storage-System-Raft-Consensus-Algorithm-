#include "raft.h"
#include <thread>
#include <chrono>
#include <cstdlib>
#include <iostream>
using namespace std;

RaftNode::RaftNode(int i):id(i),currentTerm(0),votedFor(-1),state(FOLLOWER),commitIndex(0),lastApplied(0),running(true){
	logs.push_back({0,0,""});
	electionTimeout=1500+rand()%1500;
	heartbeatTimer=0;
}

void RaftNode::start(){
	thread({loop();}).detach();
	
}

void RaftNode::loop(){
	while(running){
		this_thread::sleep_for(chrono::milliseconds(100));
		lock_guard<mutex> lock(mtx);
		
		if(state==LEADER){
			heartbeatTimer+=100;
			if(heartbeatTimer>=500){
				heartbeat();
				heartbeatTimer=0;
			}
		}
		else{
			heartbeatTimer-=100;
			if(heartbeatTimer<=0){
				becomeCandidate();
				election();
			}
		}
	}
}

void RaftNode::becomeFollower(int term){
	state=FOLLOWER;
	currentTerm=term;
	votedFor=-1;
	electionTimeout=1500+rand()%1500;
}

void RaftNode::becomeCandidate(){
	state=CANDIDATE;
	currentTerm++;
	votedFor=id;
	electionTimeout=1500+rand()%1500;
}

void RaftNode::becomeLeader(){
	state=LEADER;
	for(int i=1;i<=3;i++){
		nextIndex[i]=logs.back().index+1;
		matchIndex[i]=0;
	}
	heartbeatTimer=0;
}

void RaftNode::election(){
	int votes=1;
	int total=3;
	for(int i=1;i<=3;i++){
		if(i==id) continue;
		RequestVoteArgs args{
			currentTerm, id, logs.back().index, logs.back().term
		};
		RequestVoteReply reply = handleVote(args);
		if(reply.term>currentTerm){
			becomeFollower(reply.term);
			return;
		}
		if(reply.voteGranted) votes++;
	}
	if(votes>total/2 && state==CANDIDATE) becomeLeader();
}

void RaftNode::heartbeat(){
	for(int i=1;i<=3;i++){
		if(i==id) continue;
		int prev=nextIndex[i]-1;
		int prevTerm=logs[prev].term;
		vector<LogEntry> entries;
		for(int j=nextIndex[i];j<logs.size();j++){
			entries.push_back(logs[j]);
		}
		AppendEntriesArgs args{currentTerm, id, prev, prevTerm, entries, commitIndex};
		AppendEntriesReply reply=handleAppend(args);
		if(reply.term>currentTerm){
			becomeFollower(reply.term);
			return;
		}
		if(reply.success){
			nextIndex[i]=logs.back().index+1;
			matchIndex[i]=logs.back().index;
		}
		else nextIndex[i]--;
	}
	for(int n=logs.size()-1;n>commitIndex;n--){
		int cnt=0;
		for(int i=1;i<=3;i++){
			if(matchIndex[i]>=n) cnt++;
		}
		if(cnt>3/2 && logs[n].term==currentTerm){
			commitIndex=n;
			applyLog(n);
			break;
		}
	}
}

RequestVoteReply RaftNode::handleVote(RequestVoteArgs args) {
    lock_guard<mutex> lock(mtx);
    if (args.term < currentTerm) return {currentTerm, false};
    if (args.term > currentTerm) becomeFollower(args.term);
    bool logOk = (args.lastLogTerm > logs.back().term) ||
                 (args.lastLogTerm == logs.back().term && args.lastLogIndex >= logs.back().index);
    if ((votedFor == -1 || votedFor == args.candidateId) && logOk) {
        votedFor = args.candidateId;
        electionTimeout = 1500 + rand() % 1500;
        return {currentTerm, true};
    }
    return {currentTerm, false};
}

AppendEntriesReply RaftNode::handleAppend(AppendEntriesArgs args) {
    lock_guard<mutex> lock(mtx);
    if (args.term < currentTerm) return {currentTerm, false};
    if (args.term > currentTerm) becomeFollower(args.term);
    electionTimeout = 1500 + rand() % 1500;

    bool match = (args.prevLogIndex < (int)logs.size() && logs[args.prevLogIndex].term == args.prevLogTerm);
    if (!match) return {currentTerm, false};

    int i = args.prevLogIndex + 1;
    for (auto &e : args.entries) {
        if (i < (int)logs.size() && logs[i].term != e.term)
            logs.erase(logs.begin() + i, logs.end());
        if (i >= (int)logs.size())
            logs.push_back(e);
        i++;
    }

    if (args.leaderCommit > commitIndex)
        commitIndex = min(args.leaderCommit, (int)logs.back().index);

    while (lastApplied < commitIndex) {
        lastApplied++;
        applyLog(lastApplied);
    }
    return {currentTerm, true};
}

void RaftNode::applyLog(int idx) {
    string cmd = logs[idx].cmd;
    if (cmd.substr(0, 3) == "SET") {
        int p1 = cmd.find(' ', 4);
        string k = cmd.substr(4, p1 - 4);
        string v = cmd.substr(p1 + 1);
        kvStore[k] = v;
    }
}

bool RaftNode::setKV(string key, string val) {
    lock_guard<mutex> lock(mtx);
    if (state != LEADER) return false;
    int idx = logs.back().index + 1;
    logs.push_back({idx, currentTerm, "SET " + key + " " + val});
    return true;
}

string RaftNode::getKV(string key) {
    lock_guard<mutex> lock(mtx);
    if (kvStore.count(key)) return kvStore[key];
    return "null";
}
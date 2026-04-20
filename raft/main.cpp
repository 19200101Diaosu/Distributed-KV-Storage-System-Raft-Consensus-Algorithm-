#include "raft.h"
#include <iostream>
using namespace std;

int main() {
    RaftNode node1(1);
    RaftNode node2(2);
    RaftNode node3(3);

    node1.start();
    node2.start();
    node3.start();

    cout << "Raft cluster running...\n";

    while (true) {
        int op;
        cout << "\n1. SET  2. GET  0. EXIT: ";
        cin >> op;
        if (op == 0) break;
        if (op == 1) {
            string k, v;
            cout << "key: "; cin >> k;
            cout << "val: "; cin >> v;
            bool ok = node1.setKV(k, v);
            if (ok) cout << "SET success\n";
            else cout << "Not leader\n";
        }
        if (op == 2) {
            string k;
            cout << "key: "; cin >> k;
            cout << "val: " << node1.getKV(k) << endl;
        }
    }
    return 0;
}
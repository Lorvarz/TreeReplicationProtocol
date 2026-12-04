### Abstract

The goal of this protocol is to manage servers in a recursive tree structure. The nodes will self-organize into a tree based on the given parameters. The root of the tree will act as a router, ordering incoming state-modifying requests (M-requests) and sending them down the branches. Each node is responsible for executing the requests it receives and cascading them down to its own children, leading to a constant amount of work even as network size grows. The leaves are the ones that will respond to the client. State-reading requests (R-requests), which do not modify the state of the application running on the servers, will be sent directly to the leaves, bypassing the tree for lower latency. The leaves of the tree will communicate with each other to keep track of who is most up to date, using that information to coordinate who can respond to R-requests.

### Node Definition

This section shows what information each node type will keep track of to enact the protocol. Does not include information needed to perform requests, as that may differ between applications.

#### Client

`RootNode`: The address of the last perceived root node. It might not always point to the actual root node  
`LeavesList`: List of addresses of the leaf nodes. Needed to pick a random element and to check if an element is present, but direct iteration through the list is not needed.   
`LastState`: A monotonic read floor. Successful reads may raise it; an M-request raises it only on receipt of a complete matching leaf result.

#### Server 

`Parent`: The node’s parent in the tree. Null for the root  
`Children`: List of the node’s children in the tree. Null for leaves  
`Siblings`: List of the node’s siblings in the tree. Can be empty  
`Root`: The address of the tree’s root server  
`Size`: how many descendants the node has\
`UpToDateList`: list of up-to-date nodes; is a subset of siblings. Used by leaves to coordinate responses to R-requests  
`HighestState`: highest application state number across siblings  
`MyState`: the node’s own application state number  
`Ancestors`: the node’s parent, then its parent, continuing to the root. Refresh this list when the node’s place in the tree changes.

### 

### Normal operations

This section assumes the nodes are already organized in a tree; the [Tree Formation](#tree-formation-and-repair) section explains how nodes self-organize into a tree at startup and when nodes leave/join. We also assume all requests from the client and between servers have retry timers, stopping upon a response message. All nodes are assumed to be alive in this section; crashes are handled using the logic in the [Tree Formation](#tree-formation-and-repair) section.  
Furthermore, each client request has a sequence number attached to it. The combination of the stable client ID and its sequence number identifies a client request. A retry uses the same client ID, sequence number, and payload. If the result for an applied request is retained, it is replayed without applying the request again. This does not promise recovery if the authoritative state or retry history is lost.  
If a message is described as “cascading”, it means the receiving nodes will keep sending it down to their children until the message hits a leaf. There might be some processing involved at the intermediate nodes, but if none is specified, assume the intermediate nodes just forward it down.

Also, assume that whenever a client receives a response from a leaf, it will check if that leaf is in its `LeavesList`, and it will add the leaf to the list if not.

#### M-Request Path

The client sends the M-request to its stored `RootNode`. If it still has no complete matching leaf result after retrying, it sends the same request to a leaf. Any node other than the root passes the request up to its parent.

The root gives each new request the next state number and records it in its log. The last state it has applied, `MyState`, can be behind the last number it assigned.

A node acts as the root only if it has no parent and is the authorized root of its active tree. A detached node does not become a root by losing its parent. A node with no children in its active tree is a leaf.

Each node keeps a log of requests by state number. When a child records a request, it sends an ACK to its parent. If it receives the same request again, it sends another ACK without applying the request twice.

A parent sends one request per message. It can send later requests even if its log has a gap or a child has not ACKed an earlier request. It tracks ACKs separately for each child and retries only what that child has not ACKed. If a child ACKs state 3 but not state 2, the parent retries state 2 without resending state 3. Retries stop when the child ACKs the request or is no longer attached to that parent.

To apply requests, start at `MyState + 1` and work through the log in order. Stop at the first gap and resume when the missing request arrives. Applying a request does not wait for ACKs from children.

A leaf sends the result and its state number to the client. The client advances `LastState` only when it receives a complete matching result, not on an ACK. It does not wait for other leaves.

Then, if its final `MyState` is equal to or higher than the known `HighestState`, it sends an up-to-date notification (`UTDNotification`)  to the servers in `UpToDateList` and itself (see [Leaf Coordination](#lazy-leaf-coordination)).

#### R-Request path

The client sends its request to a server in its `LeavesList`, picking uniformly from it (could be randomly sampled or simply use a rotating index). The request holds a `state` parameter, showing the lowest state the request requires to be processed.  
If the recipient is a leaf, execute the request:  
It must check if it’s up-to-date, meaning `MyState >= request.state`  
If it is up-to-date: execute the request and send the response to the client.  
If it’s not: forward the request to one of the servers in its `UpToDateList`, picked uniformly.  
If the recipient is not a leaf:  
Respond to the client with a `NotLeaf` message, so the client can remove this server from its `LeavesList`.  
Send a `LeafNotify` message cascading down, holding the address of the client and the request info. When a leaf is reached, it sends an `UpdateLeaf` message to the client so it can add the server to its `LeavesList`. After this, the leaf will try to execute the request as described above.

Additionally, R-requests hold a `strict` parameter, which determines if the request strictly allows only the most up-to-date servers to execute it. The path above where we check `MyState >= request.state` is used when `strict = false`. If `strict = true`, then the check becomes `MyState == HighestState && MyState >= request.state`, adding the additional requirement that the node must believe to be the most up-to-date leaf to actually execute the request.

#### Lazy Leaf Coordination {#lazy-leaf-coordination}

The leaves need to coordinate with each other to figure out who is up-to-date. Each leaf node keeps an `UpToDateList` to know which of the leaves have completed the most M-requests. This list is managed peer-to-peer, with no global coordination step to reduce overhead. A node’s coordination metadata will easily become stale, and it will update it only when it becomes necessary.

When a leaf executes a request, it checks if its local state has reached `HighestState`. Only if it has reached or exceeded the highest does it perform a coordination step; otherwise it stays silent.   
**To perform a coordination step**, it sends a `UTDNotification`, holding its new state number, to the nodes in its `UpToDateList`, telling them it believes it is now up-to-date. If `MyState` reached `HighestState`, then it automatically adds itself to `UpToDateList`, but if it exceeded the highest, it makes a new list with only itself in it. It also sends the notification message to a small number of other leaves that are not up-to-date (specific number is a setting), randomly picked from the siblings array.

**When a** `UTDNotification` **is received:**  
If the message’s `state == HighestState`, then the recipient adds the sender to its `UpToDateList`, replying with a message stating the addition.  
If it exceeds the highest, the recipient replaces its `UpToDateList` with a new one containing only the sender, replying with a message acknowledging the replacement.  
If instead it’s lower, so the sender *wrongly* believes to be up-to-date, then the recipient responds with a rejection message containing its `HighestState` and its `UpToDateList` \- this is how a node lazily learns its beliefs are outdated. The stale node will update its belief to represent the new information about who is up-to-date.

**How R-requests are forwarded:**  
As stated above, clients will randomly pick a leaf node to send R-requests to, unaware of who is up-to-date and who is not. When a stale node (not up-to-date) receives a request, it forwards it to one of the nodes in its `UpToDateList`.   
The recipient of the forwarded request will itself check if it is up-to-date. If so, execute the request and acknowledge the forwarding by sending back the local `UpToDateList`.  
If the recipient finds itself also stale:  
Forward the request again to a node in its `UpToDateList`   
Send an execution rejection message to the node that forwarded the request. The message contains the local `HighestState` and `UpToDateList`, so the sender can update its stored info

This forwarding mechanism essentially performs path compression between the leaves, eventually letting each node have the latest information.

Sometimes some nodes in this forwarding DAG will crash, which can leave a leaf with an `UpToDateList` composed entirely of crashed nodes, so they don't have anyone to forward the requests to. In that case, the node should start forwarding the request to a random number of other leaves (specific number is a setting, ideally decided in tandem with the `UTDNotification` spread setting). This will eventually allow the node to reach up-to-date nodes. As usual, these forward requests can update the nodes `UpToDateList` based on the other node's replies, but only if the other node's `HighestState` is higher than my local value.

### Tree Formation and Repair {#tree-formation-and-repair}

#### Initialization

When the network is initialized, each server records its full `Ancestors` list, from its parent to the root. Refresh this list whenever a join or repair changes a node’s place in the tree.

When the network is initialized, one way to create the initial tree is to simply write it by hand.  
Alternatively, each server could be given a “priority” value. Higher priority nodes will be placed towards the root of the tree, while low priority nodes will be placed at the leaves.  
Using these priority values, the list of servers can be sorted, and each server can find its parent, children, and siblings using the same formula used to find these relationships in a heap data structure. This way, the user only needs to define a value for each node instead of painstakingly writing each relationship manually.  
The most powerful server should be the root due to the increased workload.

When the tree is initialized, each leaf will hold a `HighestState` of 0 and an `UpToDateList` that contains every other leaf. Also, every node will be given the address of the original tree root to store.

#### Branch Repair

Each child pings its parent for a heartbeat. The child counts missed replies, and the parent uses the same pings to track when it last heard from each child. A parent gives a newly attached child time to send its first heartbeat.

If a parent stops hearing from a leaf, it reports the leaf to the root after enough missed heartbeats. The root checks that the leaf is still attached as reported and has no children. The slot is free only once the root records the removal.

If a server misses enough replies from its parent, it checks its `Ancestors` list, nearest first. The first responsive ancestor still attached to the root becomes the savior and proposes the repair. If no attached ancestor responds, the orphaned part waits and tries again. This repair does not choose a new root; loss of contact with the root has its own rule below.

Reports about the same broken attachment are grouped together. Repeated reports for the same orphan head do not create extra work. The savior starts one fixed, short collection window and one bounded search down its reachable children. A distinct head that arrives after the window is handled in a later repair round.

The savior looks for free child slots in the reachable part of the tree. It tries to reconnect as many orphaned parts as it can, then favors a shallower, more even tree and less work moving nodes and catching them up. It can use the failed child's slot if the same change removes that child. An unrelated child that does not answer still takes up a slot.

Before a change is activated, the root reserves the affected slots and checks them again. Joins and other repairs must not claim the same slots at the same time. A node must be brought up to date from a verified state donor before it becomes active in its new place. If the bounded search cannot place a head safely, that head remains pending.

The first repair uses the leaf with the lowest applied state among the orphaned parts being considered, breaking ties by node ID. The plan must fit both that leaf and the head of its part of the tree. Later repairs to the same break do not need another replacement.

#### Root Replacement

A child that cannot reach its root asks its siblings whether they can reach it. More than half of the children in the root's verified voting roster must agree in the same election. Count all children on that roster, including those that do not answer. The reachable children choose the highest-priority eligible child, breaking ties by node ID. A child does not vote for competing choices in the same round, and neither a timeout nor an old vote can appoint a root.

The chosen head takes over only the part that can verify its history, leave its old attachment, and install a safe new tree. It starts from a verified prefix of the old history, including any known assignments required by that part. It does not start serving if the vote, history, or attachment cannot be verified. The old root need not grant permission. It may still be alive and serving another part of the tree; the election is neither proof that it failed nor proof that the new head has all its writes.

Servers and clients use verified root and leaf information to find the new tree. A client can move to it only when it covers the client's previous observations and any unresolved writes that may have been accepted. Otherwise the client stays with a tree that can prove that coverage, or waits. Equal state numbers in different parts do not prove coverage.

#### Split-Root Reconciliation

When two live parts of the same tree find each other, they try to merge if their authority, membership and history can be verified. The two heads reserve their parts for this pair only. The head with the smaller node ID coordinates; the higher-priority of the two heads becomes the root of the joined tree, with node ID breaking a tie. Both parts agree to one tree over their combined membership.

Each part stops assigning requests and seals its history at a fixed state number. The seal includes all requests already assigned, even if some have not finished applying or no client has received a result. The coordinator verifies the inputs and finds the common prefix they still share before replaying anything. It cannot merge if a participant or required part of the history is unverified. An unreachable part is not an empty one.

For eligible histories, let `nA` and `nB` count the servers in the two sealed branches, and `rA` and `rB` count their requests after the common prefix, before removing duplicates. The score for keeping A as the base is `nA*rB + nB*(rA+rB)`; swap A and B for B's score. Use the lower score, breaking ties between eligible bases by stable root ID. This decides which history to keep first, not which server becomes the root.

Keep the base history and append the other part's new requests in their original order. Include an identical request key and payload only once. If the same key has different payloads or an input cannot be verified, do not choose one or skip it. The coordinator prepares one merged state and retry history. Both sealed heads agree to that decision before the coordinator publishes it. Replicas install the verified state and retry records instead of replaying the old history themselves. A disconnection does not cancel a seal or let a different head publish; retry the same merge when contact returns.

While histories differ, a client stays with a part that can prove it covers the client's history. A leaf checks that history as well as the client's minimum state. Delayed requests and replies from an old history cannot be used as requests or replies in a new one.

A server that has stopped client service for reconciliation sends no new client results until it has installed and activated the verified merge. Every activated replica starts with all valid retained requests from both parts, at a state at least as high as both seals. Clients keep their scalar `LastState` without translation and never reduce it on a retry. Split-time results may change; a retry after the merge returns the retained merged result without applying the request again. Only an applying leaf returns a complete mutation result; there is no separate state-number receipt.

The joined tree keeps the history and membership evidence needed to merge with another part later. Each merge is between two trees, but it is not limited to the first pair. The order in which parts merge can change which history is kept first and what results are retained.

See [Split-root cutover](docs/split-root-cutover.md) for the message, fencing and install rules.

#### A New Server Joins

The new server sends a join request to the root. Starting at the root, look for a vacant child slot. If the current node is full, go down to its child with the smallest `Size`, breaking ties by node ID. Repeat until there is a free slot.

The chosen parent sends a copy of its applied state and saved results, along with any freshness information it has collected from nearby leaves. The new server starts serving once it has the copy and the root has recorded the join. Its parent then sends requests newer than the copy so it can catch up.

If the join cannot go ahead yet, the new server retries for a limited time. The root plans each retry using the current tree. If a failed parent has been removed, the root can choose another one.
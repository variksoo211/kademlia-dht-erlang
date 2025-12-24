Kademlia DHT – Instructions
Author: Youssef Aidi
Course: Applicazioni Distribuite e Cloud Computing
Professor: Claudio Mezzina
University of Urbino "Carlo Bo"

------------------------------------------------------------
1. FILE DESCRIPTIONS
------------------------------------------------------------

1) kademlia_util.erl
   Contains:
   - ID generation
   - XOR distance
   - Key hashing
   - Bucket insertion logic
   - Closest-nodes selection

2) kademlia_node.erl
   Contains:
   - Node state definition
   - Message loop (PING, STORE, FIND_NODE, FIND_VALUE)
   - JOIN protocol
   - Bucket updates
   - Periodic republish mechanism

3) kademlia_test.erl
   Contains:
   - Network creation function
   - Random key storage helper
   - Lookup performance measurement

------------------------------------------------------------
2. HOW TO RUN THE CODE (TERMINAL COMMANDS)
------------------------------------------------------------

IMPORTANT:
In the Erlang shell, do NOT type the numbers like “1>”.
Type only what appears after them.

------------------------------------------------------------
A) Start Erlang
------------------------------------------------------------
Open terminal in the project folder, then type:

erl

------------------------------------------------------------
B) Compile all modules
------------------------------------------------------------
Type:

c(kademlia_util).
c(kademlia_node).
c(kademlia_test).

------------------------------------------------------------
C) Single-node test (store + lookup)
------------------------------------------------------------
Type:

c(kademlia_util).
c(kademlia_node).

N = kademlia_node:start(8, 5000).
kademlia_node:store(N, <<"hello">>, "world").
kademlia_node:find_value(N, <<"hello">>).

------------------------------------------------------------
D) Create a Kademlia network
------------------------------------------------------------
Type:

c(kademlia_util).
c(kademlia_node).
c(kademlia_test).

Nodes = kademlia_test:start_network(8, 5000, 10).

------------------------------------------------------------
E) Store random keys across the network
------------------------------------------------------------
Type:

kademlia_test:random_store(Nodes, 8, 50, <<"k">>).

------------------------------------------------------------
F) Measure lookup performance
------------------------------------------------------------
Type:

kademlia_test:measure_lookup(Nodes, 8, 100, <<"k">>).

------------------------------------------------------------
G) Demonstrate periodic republish
------------------------------------------------------------
Type:

c(kademlia_util).
c(kademlia_node).

B = kademlia_node:start(8, 5000).
N = kademlia_node:start(8, 5000, B).

kademlia_node:store(N, <<"auto">>, "republish_demo").

%% Wait at least 5 seconds
kademlia_node:find_value(B, <<"auto">>).

------------------------------------------------------------
H) Exit Erlang
------------------------------------------------------------
Type:

q().

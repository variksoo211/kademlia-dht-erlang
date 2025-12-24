%%% ------------------------------------------------------------
%%% kademlia_test.erl
%%% Helper functions to start networks and measure performance
%%% ------------------------------------------------------------
-module(kademlia_test).

-export([
    start_network/3,
    random_store/4,
    measure_lookup/4
]).

%% @doc Start a network with N nodes (1 bootstrap + N-1 joining).
%% Returns [BootstrapPid | OtherPids].
start_network(K, T, N) when N >= 1 ->
    B = kademlia_node:start(K, T),
    Others = start_nodes(N - 1, K, T, B, []),
    [B | Others].

start_nodes(0, _K, _T, _Bootstrap, Acc) ->
    lists:reverse(Acc);
start_nodes(N, K, T, Bootstrap, Acc) ->
    Pid = kademlia_node:start(K, T, Bootstrap),
    start_nodes(N - 1, K, T, Bootstrap, [Pid | Acc]).

%% @doc Store M random keys on a random node from the list.
random_store(Nodes, K, M, Prefix) ->
    random_store_loop(Nodes, K, M, Prefix, 1).

random_store_loop(_Nodes, _K, 0, _Prefix, _I) ->
    ok;
random_store_loop(Nodes, K, M, Prefix, I) ->
    %% Choose random node
    Pid = lists:nth(rand:uniform(length(Nodes)), Nodes),
    Key = <<Prefix/binary, "_", I:32/integer>>,
    Value = {Key, some_value},
    _ = kademlia_node:store(Pid, Key, Value),
    random_store_loop(Nodes, K, M - 1, Prefix, I + 1).

%% @doc Measure average lookup time over R repetitions.
%% Picks random node and random key each time.
measure_lookup(Nodes, K, R, Prefix) ->
    %% we'll just call find_value/2 and use timer:tc
    {TotalTime, _LastResult} =
        timer:tc(
          fun() ->
                  measure_lookup_loop(Nodes, K, R, Prefix)
          end),
    AvgUs = TotalTime / R,
    io:format("Average lookup time (~p reps): ~p microseconds~n",
              [R, AvgUs]),
    AvgUs.

measure_lookup_loop(_Nodes, _K, 0, _Prefix) ->
    ok;
measure_lookup_loop(Nodes, K, R, Prefix) ->
    %% Construct a key that we (probably) stored
    I = rand:uniform(1000),
    Key = <<Prefix/binary, "_", I:32/integer>>,
    %% Choose random node to perform lookup
    Pid = lists:nth(rand:uniform(length(Nodes)), Nodes),
    _Res = kademlia_node:find_value(Pid, Key),
    measure_lookup_loop(Nodes, K, R - 1, Prefix).

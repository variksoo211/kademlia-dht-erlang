%%% ------------------------------------------------------------
%%% kademlia_node.erl
%%% Kademlia node process (store/find + join + buckets + republish)
%%% ------------------------------------------------------------
-module(kademlia_node).

-export([
    start/2,
    start/3,
    ping/1,
    store/3,
    find_node/2,
    find_value/2
]).

-define(KROUTING, 8).  %% max nodes per bucket / query

-record(state, {
    id,           %% integer node ID
    k,            %% number of bits in ID space
    t,            %% republish interval (ms)
    buckets = #{},%% routing table: #{Index => [ {NodeId, Pid} ]}
    store = #{}   %% key/value store: #{KeyId => Value}
}).

%% ------------------------------------------------------------
%% Public API
%% ------------------------------------------------------------

%% @doc Start a bootstrap node (first node in the network)
start(K, T) ->
    spawn(fun() -> init(K, T, none) end).

%% @doc Start a node that joins via BootstrapPid
start(K, T, BootstrapPid) ->
    spawn(fun() -> init(K, T, {bootstrap, BootstrapPid}) end).

%% @doc High-level ping: return {pong, NodeId} | timeout
ping(NodePid) ->
    Ref = make_ref(),
    NodePid ! {ping, self(), Ref},
    receive
        {pong, Ref, NodeId} ->
            {pong, NodeId}
    after 2000 ->
        timeout
    end.

%% @doc Store Key/Value on a particular node.
%% Returns {ok, KeyId} or timeout.
store(NodePid, Key, Value) ->
    Ref = make_ref(),
    NodePid ! {store, self(), Ref, Key, Value},
    receive
        {store_ok, Ref, KeyId} ->
            {ok, KeyId}
    after 2000 ->
        timeout
    end.

%% @doc Ask a node for the K closest nodes to TargetId.
find_node(NodePid, TargetId) ->
    Ref = make_ref(),
    NodePid ! {find_node, self(), Ref, TargetId},
    receive
        {find_node_result, Ref, Nodes} ->
            Nodes
    after 2000 ->
        timeout
    end.

%% @doc Find the value for Key or get closest nodes.
%% Returns {ok, Value} | {nodes, [NodeInfo]} | timeout.
find_value(NodePid, Key) ->
    Ref = make_ref(),
    NodePid ! {find_value, self(), Ref, Key},
    receive
        {find_value_ok, Ref, Value} ->
            {ok, Value};
        {find_value_nodes, Ref, Nodes} ->
            {nodes, Nodes}
    after 2000 ->
        timeout
    end.

%% ------------------------------------------------------------
%% Internal
%% ------------------------------------------------------------

init(K, T, BootstrapInfo) ->
    %% Seed the RNG for new_id/1 (simple seed)
    _ = rand:seed(exsplus, erlang:timestamp()),
    NodeId = kademlia_util:new_id(K),

    io:format("~p started with ID ~p~n", [self(), NodeId]),

    State0 = #state{
        id = NodeId,
        k = K,
        t = T,
        buckets = #{},
        store = #{}
    },

    State1 =
        case BootstrapInfo of
            none ->
                %% First node in the network: no join needed
                State0;
            {bootstrap, BootstrapPid} ->
                %% Join via bootstrap node
                join(BootstrapPid, State0)
        end,

    %% Schedule first republish
    erlang:send_after(T, self(), republish),

    loop(State1).

%% ------------------------------------------------------------
%% JOIN protocol (very simplified)
%% ------------------------------------------------------------

join(BootstrapPid, State0 = #state{id = SelfId, buckets = Buckets0}) ->
    Ref = make_ref(),
    %% Ask bootstrap its ID via ping
    BootstrapPid ! {ping, self(), Ref},
    NewState =
        receive
            {pong, Ref, BootstrapId} ->
                %% Insert bootstrap into our buckets
                Buckets1 =
                    kademlia_util:insert_node(
                        SelfId,
                        {BootstrapId, BootstrapPid},
                        Buckets0,
                        ?KROUTING),
                State1 = State0#state{buckets = Buckets1},

                %% Introduce ourselves to bootstrap so it also learns about us
                BootstrapPid ! {hello_new_node, SelfId, self()},

                %% (Optional) Ask bootstrap for neighbors close to us
                Ref2 = make_ref(),
                BootstrapPid ! {find_node, self(), Ref2, SelfId},
                receive
                    {find_node_result, Ref2, Nodes} ->
                        %% Insert all returned nodes into our buckets
                        Buckets2 =
                            lists:foldl(
                              fun({NId, NPid}, BsAcc) ->
                                      kademlia_util:insert_node(
                                        SelfId, {NId, NPid}, BsAcc, ?KROUTING)
                              end,
                              State1#state.buckets,
                              Nodes),
                        State1#state{buckets = Buckets2}
                after 1000 ->
                    %% If no response, just keep bootstrap
                    State1
                end;
            _Other ->
                %% If ping fails, we keep initial state
                State0
        after 1000 ->
            %% Timeout: bootstrap not reachable
            State0
        end,
    NewState.

%% ------------------------------------------------------------
%% Helper to update buckets when we see another node
%% ------------------------------------------------------------

add_contact(State = #state{id = SelfId, buckets = Buckets0},
            NodeId, Pid) ->
    Buckets1 =
        kademlia_util:insert_node(
          SelfId, {NodeId, Pid}, Buckets0, ?KROUTING),
    State#state{buckets = Buckets1}.

%% ------------------------------------------------------------
%% REPUBLISH: periodically re-send all (KeyId, Value) to neighbors
%% ------------------------------------------------------------

do_republish(State = #state{
                        id = SelfId,
                        store = Store,
                        buckets = Buckets}) ->
    %% For each stored key, send it to closest known nodes
    KeyList = maps:to_list(Store),
    lists:foreach(
      fun({KeyId, Value}) ->
              Nodes = kademlia_util:closest_nodes(
                        KeyId, Buckets, ?KROUTING),
              lists:foreach(
                fun({_NId, NPid}) ->
                        %% Send store_republish with our ID and PID
                        NPid ! {store_republish, SelfId, self(), KeyId, Value}
                end,
                Nodes)
      end,
      KeyList),
    State.

%% ------------------------------------------------------------
%% Main loop
%% ------------------------------------------------------------

loop(State = #state{}) ->
    receive
        %% ----------------------------------------------------
        %% PING
        %% ----------------------------------------------------
        {ping, From, Ref} ->
            %% Reply with our ID
            From ! {pong, Ref, State#state.id},
            loop(State);

        %% ----------------------------------------------------
        %% New node introduction
        %% A joining node tells us its ID and Pid so we can add it
        %% to our routing table.
        %% ----------------------------------------------------
        {hello_new_node, NodeId, Pid} ->
            State1 = add_contact(State, NodeId, Pid),
            loop(State1);

        %% ----------------------------------------------------
        %% STORE(Key, Value)
        %% We hash the key into the K-bit space and put it in store.
        %% ----------------------------------------------------
        {store, From, Ref, Key, Value} ->
            KBits = State#state.k,
            KeyId = kademlia_util:key_id(Key, KBits),
            Store0 = State#state.store,
            Store1 = Store0#{ KeyId => Value },
            State1 = State#state{ store = Store1 },
            From ! {store_ok, Ref, KeyId},
            loop(State1);

        %% ----------------------------------------------------
        %% STORE_REPUBLISH: another node republishes a key to us
        %% We store it and update buckets with that node.
        %% ----------------------------------------------------
        {store_republish, NodeId, Pid, KeyId, Value} ->
            Store0 = State#state.store,
            Store1 = Store0#{ KeyId => Value },
            State1 = State#state{ store = Store1 },
            State2 = add_contact(State1, NodeId, Pid),
            loop(State2);

        %% ----------------------------------------------------
        %% FIND_NODE(TargetId)
        %% Return up to KROUTING closest nodes to TargetId
        %% based on our current buckets.
        %% ----------------------------------------------------
        {find_node, From, Ref, TargetId} ->
            Nodes = kademlia_util:closest_nodes(
                        TargetId,
                        State#state.buckets,
                        ?KROUTING),
            From ! {find_node_result, Ref, Nodes},
            loop(State);

        %% ----------------------------------------------------
        %% FIND_VALUE(Key)
        %% If we have the value locally, return it.
        %% Otherwise, return closest nodes (like Kademlia).
        %% ----------------------------------------------------
        {find_value, From, Ref, Key} ->
            KBits = State#state.k,
            KeyId = kademlia_util:key_id(Key, KBits),
            Store = State#state.store,
            case maps:get(KeyId, Store, undefined) of
                undefined ->
                    Nodes = kademlia_util:closest_nodes(
                                KeyId,
                                State#state.buckets,
                                ?KROUTING),
                    From ! {find_value_nodes, Ref, Nodes},
                    loop(State);
                Value ->
                    From ! {find_value_ok, Ref, Value},
                    loop(State)
            end;

        %% ----------------------------------------------------
        %% REPUBLISH TIMER
        %% ----------------------------------------------------
        republish ->
            State1 = do_republish(State),
            %% Schedule next republish
            erlang:send_after(State#state.t, self(), republish),
            loop(State1);

        %% ----------------------------------------------------
        %% Unknown messages for now
        %% ----------------------------------------------------
        Other ->
            io:format("~p received unknown message: ~p~n", [self(), Other]),
            loop(State)
    end.

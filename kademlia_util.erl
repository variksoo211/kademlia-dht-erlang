%%% ------------------------------------------------------------
%%% kademlia_util.erl
%%% Utilities for IDs, distances, buckets
%%% ------------------------------------------------------------
-module(kademlia_util).

-export([
    new_id/1,
    distance/2,
    key_id/2,
    most_significant_bit/1,
    insert_node/4,
    closest_nodes/3
]).

%%% ------------------------------------------------------------
%%% RANDOM ID GENERATION (FIXED!)
%%% ------------------------------------------------------------

%% @doc Generate a random K-bit ID (0 .. 2^K - 1)
%% FIX: Use crypto:strong_rand_bytes so each node gets DIFFERENT ID
new_id(K) when K > 0 ->
    Max = (1 bsl K) - 1,
    %% Generate 4 bytes = 32-bit integer
    <<R:32>> = crypto:strong_rand_bytes(4),
    R rem (Max + 1).

%%% ------------------------------------------------------------
%%% DISTANCE AND HASH
%%% ------------------------------------------------------------

%% @doc XOR distance between two IDs
distance(A, B) ->
    A bxor B.

%% @doc Hash a term into a K-bit integer ID
key_id(Term, K) when K > 0 ->
    Max = (1 bsl K) - 1,
    erlang:phash2(Term, Max + 1).

%%% ------------------------------------------------------------
%%% MOST SIGNIFICANT BIT
%%% ------------------------------------------------------------

%% @doc Most significant bit position (0-based).
most_significant_bit(0) ->
    -1;
most_significant_bit(N) when N > 0 ->
    msb(N, 0).

msb(0, Pos) ->
    Pos - 1;
msb(N, Pos) ->
    msb(N bsr 1, Pos + 1).

%%% ------------------------------------------------------------
%%% BUCKET OPERATIONS
%%% ------------------------------------------------------------

%% @doc Insert or refresh a node in the buckets
insert_node(SelfId, {NodeId, Pid}, Buckets, KRouting) ->
    case SelfId =:= NodeId of
        true ->
            %% Don't store ourselves
            Buckets;
        false ->
            D = distance(SelfId, NodeId),
            I = most_significant_bit(D),
            case I < 0 of
                true ->
                    Buckets;
                false ->
                    List0 = maps:get(I, Buckets, []),
                    %% Remove old entry for same NodeId if present
                    List1 = lists:keydelete(NodeId, 1, List0),
                    List2 = [{NodeId, Pid} | List1],
                    %% Keep only up to KRouting nodes
                    LimitedLen = erlang:min(KRouting, length(List2)),
                    List3 = lists:sublist(List2, LimitedLen),
                    maps:put(I, List3, Buckets)
            end
    end.

%% @doc Return up to KRouting closest nodes to TargetId from all buckets.
closest_nodes(TargetId, Buckets, KRouting) ->
    %% Flatten all nodes
    AllNodes =
        [ {distance(TargetId, NodeId), NodeId, Pid}
          || {_Idx, Nodes} <- maps:to_list(Buckets),
             {NodeId, Pid} <- Nodes ],

    %% Sort by distance
    Sorted = lists:sort(
        fun({D1, _, _}, {D2, _, _}) -> D1 =< D2 end,
        AllNodes
    ),

    LimitedLen = erlang:min(KRouting, length(Sorted)),
    Trimmed = lists:sublist(Sorted, LimitedLen),

    %% Return only {NodeId, Pid}
    [ {NodeId, Pid} || {_D, NodeId, Pid} <- Trimmed ].

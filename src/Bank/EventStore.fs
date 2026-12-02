/// Event store: append-only streamy událostí s optimistickou konkurencí.
module Bank.EventStore

open System
open System.Collections.Generic

/// Očekávaná verze streamu při zápisu (verze = počet událostí ve streamu).
type ExpectedVersion =
    | Any
    | NoStream
    | Exactly of int64

type RecordedEvent<'e> =
    {
        StreamId: string
        /// Pořadí události ve streamu, od 1.
        Version: int64
        /// Pořadí události v celém storu, od 1 (pro projekce).
        Position: int64
        Timestamp: DateTimeOffset
        Event: 'e
    }

type AppendError = WrongExpectedVersion of streamId: string * expected: ExpectedVersion * actual: int64

type IEventStore<'e> =
    /// Události streamu od dané verze (včetně).
    abstract ReadStream: streamId: string * fromVersion: int64 -> RecordedEvent<'e> list
    /// Všechny události storu od dané pozice (včetně), v pořadí zápisu.
    abstract ReadAll: fromPosition: int64 -> RecordedEvent<'e> list
    /// Atomicky připojí události; vrací novou verzi streamu.
    abstract Append: streamId: string * expected: ExpectedVersion * events: 'e list -> Result<int64, AppendError>

let isExpected (expected: ExpectedVersion) (actual: int64) =
    match expected with
    | Any -> true
    | NoStream -> actual = 0L
    | Exactly version -> actual = version

/// Indexy v paměti sdílené in-memory i souborovým storem.
/// Není vláknově bezpečný – volající drží zámek.
type EventLog<'e>() =
    let streams = Dictionary<string, ResizeArray<RecordedEvent<'e>>>()
    let all = ResizeArray<RecordedEvent<'e>>()

    member _.Version(streamId: string) =
        match streams.TryGetValue streamId with
        | true, events -> int64 events.Count
        | false, _ -> 0L

    member _.LastPosition = int64 all.Count

    member _.Add(recorded: RecordedEvent<'e>) =
        match streams.TryGetValue recorded.StreamId with
        | true, events -> events.Add recorded
        | false, _ -> streams[recorded.StreamId] <- ResizeArray [ recorded ]

        all.Add recorded

    member _.ReadStream(streamId: string, fromVersion: int64) =
        match streams.TryGetValue streamId with
        | true, events ->
            let skip = int (max 0L (fromVersion - 1L))
            [ for i in skip .. events.Count - 1 -> events[i] ]
        | false, _ -> []

    member _.ReadAll(fromPosition: int64) =
        let skip = int (max 0L (fromPosition - 1L))
        [ for i in skip .. all.Count - 1 -> all[i] ]

    /// Připraví záznamy pro zápis (zatím je nepřidá).
    member this.Prepare(streamId: string, events: 'e list, timestamp: DateTimeOffset) =
        let version = this.Version streamId
        let position = this.LastPosition

        events
        |> List.mapi (fun i event ->
            { StreamId = streamId
              Version = version + int64 i + 1L
              Position = position + int64 i + 1L
              Timestamp = timestamp
              Event = event })

/// Event store v paměti (testy, demo).
type InMemoryEventStore<'e>(clock: unit -> DateTimeOffset) =
    let log = EventLog<'e>()
    let gate = obj ()

    new() = InMemoryEventStore<'e>(fun () -> DateTimeOffset.UtcNow)

    interface IEventStore<'e> with
        member _.ReadStream(streamId, fromVersion) =
            lock gate (fun () -> log.ReadStream(streamId, fromVersion))

        member _.ReadAll(fromPosition) =
            lock gate (fun () -> log.ReadAll fromPosition)

        member _.Append(streamId, expected, events) =
            lock gate (fun () ->
                let actual = log.Version streamId

                if not (isExpected expected actual) then
                    Error(WrongExpectedVersion(streamId, expected, actual))
                else
                    let recorded = log.Prepare(streamId, events, clock ())
                    recorded |> List.iter log.Add
                    Ok(actual + int64 recorded.Length))

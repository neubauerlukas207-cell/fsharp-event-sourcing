module Bank.Tests.EventStoreTests

open System
open System.IO
open System.Threading.Tasks
open Expecto
open Bank.Domain
open Bank.EventStore
open Bank.FileEventStore
open Bank.Serialization
open Bank.Tests.Generators

let private events (recorded: RecordedEvent<'e> list) = recorded |> List.map (fun r -> r.Event)

/// Společná sada testů pro každou implementaci IEventStore.
let contract (name: string) (withStore: (IEventStore<AccountEvent> -> unit) -> unit) =
    testList
        name
        [ testCase "appends and reads a stream in order"
          <| fun () ->
              withStore (fun store ->
                  let result =
                      store.Append("s1", NoStream, [ AccountOpened "A"; MoneyDeposited 10m; MoneyDeposited 5m ])

                  Expect.equal result (Ok 3L) "new version"
                  let read = store.ReadStream("s1", 1L)
                  Expect.equal (events read) [ AccountOpened "A"; MoneyDeposited 10m; MoneyDeposited 5m ] "events"
                  Expect.equal (read |> List.map (fun r -> r.Version)) [ 1L; 2L; 3L ] "versions"
                  Expect.equal (store.ReadStream("s1", 3L) |> events) [ MoneyDeposited 5m ] "read from version"
                  Expect.isEmpty (store.ReadStream("missing", 1L)) "missing stream")

          testCase "rejects a wrong expected version"
          <| fun () ->
              withStore (fun store ->
                  store.Append("s1", NoStream, [ AccountOpened "A"; MoneyDeposited 1m ]) |> ignore

                  Expect.equal
                      (store.Append("s1", Exactly 1L, [ MoneyDeposited 2m ]))
                      (Error(WrongExpectedVersion("s1", Exactly 1L, 2L)))
                      "stale version"

                  Expect.equal
                      (store.Append("s1", NoStream, [ MoneyDeposited 2m ]))
                      (Error(WrongExpectedVersion("s1", NoStream, 2L)))
                      "stream exists"

                  Expect.equal (store.ReadStream("s1", 1L)).Length 2 "nothing was written")

          testCase "two writers with the same expected version: only the first wins"
          <| fun () ->
              withStore (fun store ->
                  store.Append("acc", NoStream, [ AccountOpened "A" ]) |> ignore
                  // Oba si přečetli verzi 1 a rozhodli se zapsat.
                  let first = store.Append("acc", Exactly 1L, [ MoneyDeposited 10m ])
                  let second = store.Append("acc", Exactly 1L, [ MoneyWithdrawn 10m ])
                  Expect.equal first (Ok 2L) "first writer"
                  Expect.equal second (Error(WrongExpectedVersion("acc", Exactly 1L, 2L))) "second writer")

          testCase "global positions interleave streams in commit order"
          <| fun () ->
              withStore (fun store ->
                  store.Append("a", Any, [ AccountOpened "A" ]) |> ignore
                  store.Append("b", Any, [ AccountOpened "B" ]) |> ignore
                  store.Append("a", Any, [ MoneyDeposited 1m ]) |> ignore
                  let all = store.ReadAll 1L

                  Expect.equal
                      (all |> List.map (fun r -> r.StreamId, r.Position))
                      [ "a", 1L; "b", 2L; "a", 3L ]
                      "order"

                  Expect.equal (store.ReadAll 3L |> List.map (fun r -> r.Position)) [ 3L ] "from position")

          testCase "parallel appends keep positions contiguous and versions per stream"
          <| fun () ->
              withStore (fun store ->
                  Parallel.For(
                      0,
                      200,
                      fun i -> store.Append($"s{i % 4}", Any, [ MoneyDeposited(decimal (i + 1)) ]) |> ignore
                  )
                  |> ignore

                  let all = store.ReadAll 1L
                  Expect.equal (all |> List.map (fun r -> r.Position)) [ 1L .. 200L ] "positions"

                  for s in 0..3 do
                      let versions = store.ReadStream($"s{s}", 1L) |> List.map (fun r -> r.Version)
                      Expect.equal versions [ 1L .. 50L ] $"versions of s{s}") ]

/// Čtení souboru, který má store otevřený pro zápis.
let private readShared (path: string) =
    use stream =
        new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite)

    use reader = new StreamReader(stream)
    reader.ReadToEnd()

let private fileStore (path: string) =
    new FileEventStore<AccountEvent>(path, accountCodec)

[<Tests>]
let tests =
    testList
        "Event store"
        [ contract "in-memory" (fun test -> test (InMemoryEventStore<AccountEvent>()))

          contract "file (JSON lines)" (fun test ->
              use dir = new TempDir()
              use store = fileStore (dir.File "events.jsonl")
              test store)

          testList
              "file specifics"
              [ testCase "events survive reopening"
                <| fun () ->
                    use dir = new TempDir()
                    let path = dir.File "events.jsonl"

                    let before =
                        use store = fileStore path
                        let s = store :> IEventStore<_>

                        s.Append("a", NoStream, [ AccountOpened "Řehoř"; MoneyDeposited 12.34m ])
                        |> ignore

                        s.Append("b", NoStream, [ AccountOpened "B" ]) |> ignore
                        s.ReadAll 1L

                    use reopened = fileStore path
                    let s = reopened :> IEventStore<_>
                    Expect.equal (s.ReadAll 1L) before "same events, versions, positions and timestamps"
                    Expect.equal (s.Append("a", Exactly 2L, [ MoneyWithdrawn 1m ])) (Ok 3L) "versions continue"

                testCase "one commit is one line, the file is only appended to"
                <| fun () ->
                    use dir = new TempDir()
                    let path = dir.File "events.jsonl"
                    use store = fileStore path
                    let s = store :> IEventStore<_>
                    s.Append("a", NoStream, [ AccountOpened "A"; MoneyDeposited 1m ]) |> ignore
                    let first = readShared path
                    s.Append("a", Any, [ MoneyDeposited 2m ]) |> ignore
                    let second = readShared path
                    Expect.equal (first.Split('\n', StringSplitOptions.RemoveEmptyEntries)).Length 1 "one line"
                    Expect.stringStarts second first "old content is untouched"
                    Expect.equal (second.Split('\n', StringSplitOptions.RemoveEmptyEntries)).Length 2 "two lines"

                testCase "a torn last write (crash) is discarded and the log stays usable"
                <| fun () ->
                    use dir = new TempDir()
                    let path = dir.File "events.jsonl"

                    do
                        use store = fileStore path
                        (store :> IEventStore<_>).Append("a", NoStream, [ AccountOpened "A" ]) |> ignore

                    // Zápis spadl uprostřed řádku.
                    File.AppendAllText(path, """{"stream":"a","timestamp":"2026-01-01T00:00:00Z","ev""")

                    do
                        use store = fileStore path
                        let s = store :> IEventStore<_>
                        Expect.equal (s.ReadAll 1L |> events) [ AccountOpened "A" ] "only the complete commit"
                        Expect.equal (s.Append("a", Exactly 1L, [ MoneyDeposited 3m ])) (Ok 2L) "append works"

                    use store = fileStore path

                    Expect.equal
                        ((store :> IEventStore<_>).ReadAll 1L |> events)
                        [ AccountOpened "A"; MoneyDeposited 3m ]
                        "log is consistent after the next restart"

                testCase "a corrupted line in the middle is reported, not skipped"
                <| fun () ->
                    use dir = new TempDir()
                    let path = dir.File "events.jsonl"

                    do
                        use store = fileStore path
                        (store :> IEventStore<_>).Append("a", NoStream, [ AccountOpened "A" ]) |> ignore

                    File.AppendAllText(path, "not json\n")

                    Expect.throwsC (fun () -> fileStore path |> ignore) (fun ex ->
                        match ex with
                        | CorruptedEventLog(_, line, _) -> Expect.equal line 2 "line number"
                        | _ -> failtestf "unexpected exception %A" ex) ] ]

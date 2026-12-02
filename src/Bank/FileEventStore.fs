/// Souborový event store: append-only JSON lines, jeden řádek = jeden commit.
module Bank.FileEventStore

open System
open System.IO
open System.Text
open Bank.EventStore
open Bank.Serialization

exception CorruptedEventLog of path: string * line: int * reason: string

/// Při startu načte celý soubor do paměťových indexů a dál jen připisuje
/// na konec. Soubor drží otevřený pro zápis, takže do něj nemůže psát
/// jiná instance (jeden zapisovatel).
type FileEventStore<'e>(path: string, codec: Codec<'e>, clock: unit -> DateTimeOffset) =
    let log = EventLog<'e>()
    let gate = obj ()

    /// Načte commity; neúplný poslední řádek (pád během zápisu) se zahodí.
    let load () =
        if File.Exists path then
            let bytes = File.ReadAllBytes path
            let mutable start = 0
            let mutable lineNo = 0
            let mutable validEnd = 0

            while start < bytes.Length do
                let newline = Array.IndexOf(bytes, byte '\n', start)

                if newline < 0 then
                    // Řádek bez ukončení: zápis nedoběhl, commit se nepočítá.
                    start <- bytes.Length
                else
                    lineNo <- lineNo + 1
                    let line = Encoding.UTF8.GetString(bytes, start, newline - start)

                    if not (String.IsNullOrWhiteSpace line) then
                        match decodeCommit codec line with
                        | Error reason -> raise (CorruptedEventLog(path, lineNo, reason))
                        | Ok events ->
                            for e in events do
                                if e.Version <> log.Version e.StreamId + 1L || e.Position <> log.LastPosition + 1L then
                                    raise (CorruptedEventLog(path, lineNo, "events are out of order"))

                                log.Add e

                    start <- newline + 1
                    validEnd <- start

            if validEnd < bytes.Length then
                use fs = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None)
                fs.SetLength(int64 validEnd)

    do
        match Path.GetDirectoryName(Path.GetFullPath path) with
        | null
        | "" -> ()
        | dir -> Directory.CreateDirectory dir |> ignore

        load ()

    let writer = new FileStream(path, FileMode.Append, FileAccess.Write, FileShare.Read)

    new(path, codec) = new FileEventStore<'e>(path, codec, (fun () -> DateTimeOffset.UtcNow))

    member _.Path = path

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
                elif List.isEmpty events then
                    Ok actual
                else
                    let recorded = log.Prepare(streamId, events, clock ())
                    let bytes = Encoding.UTF8.GetBytes(encodeCommit codec recorded + "\n")
                    writer.Write(bytes, 0, bytes.Length)
                    // Zápis je potvrzený až po fyzickém uložení na disk.
                    writer.Flush(true)
                    recorded |> List.iter log.Add
                    Ok(actual + int64 recorded.Length))

    interface IDisposable with
        member _.Dispose() = writer.Dispose()

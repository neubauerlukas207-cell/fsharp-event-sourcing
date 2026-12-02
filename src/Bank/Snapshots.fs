/// Snapshoty stavu agregátu – jen zrychlení načítání, ne zdroj pravdy.
module Bank.Snapshots

open System.Collections.Concurrent
open System.IO
open System.Text.Json.Nodes

type Snapshot<'s> = { Version: int64; State: 's }

type ISnapshotStore<'s> =
    abstract TryLoad: streamId: string -> Snapshot<'s> option
    abstract Save: streamId: string * snapshot: Snapshot<'s> -> unit

type InMemorySnapshotStore<'s>() =
    let snapshots = ConcurrentDictionary<string, Snapshot<'s>>()

    interface ISnapshotStore<'s> with
        member _.TryLoad(streamId) =
            match snapshots.TryGetValue streamId with
            | true, snapshot -> Some snapshot
            | false, _ -> None

        member _.Save(streamId, snapshot) =
            snapshots.AddOrUpdate(
                streamId,
                snapshot,
                fun _ existing ->
                    if snapshot.Version > existing.Version then
                        snapshot
                    else
                        existing
            )
            |> ignore

/// Jeden JSON soubor na stream. Poškozený nebo neznámý snapshot se ignoruje
/// – stav se pak prostě složí ze všech událostí.
type FileSnapshotStore<'s>(directory: string, encode: 's -> JsonObject, decode: JsonObject -> Result<'s, string>) =
    let schemaVersion = 1
    do Directory.CreateDirectory directory |> ignore

    let fileOf (streamId: string) =
        let safe =
            String.collect
                (fun c ->
                    if System.Char.IsLetterOrDigit c || c = '-' then
                        string c
                    else
                        "_")
                streamId

        Path.Combine(directory, safe + ".json")

    interface ISnapshotStore<'s> with
        member _.TryLoad(streamId) =
            let file = fileOf streamId

            if not (File.Exists file) then
                None
            else
                try
                    let o = JsonNode.Parse(File.ReadAllText file).AsObject()

                    if o["schema"].GetValue<int>() <> schemaVersion then
                        None
                    else
                        match decode (o["state"].AsObject()) with
                        | Ok state ->
                            Some
                                { Version = o["version"].GetValue<int64>()
                                  State = state }
                        | Error _ -> None
                with _ ->
                    None

        member _.Save(streamId, snapshot) =
            let o = JsonObject()
            o["schema"] <- JsonValue.Create(schemaVersion)
            o["version"] <- JsonValue.Create(snapshot.Version)
            o["state"] <- encode snapshot.State
            let file = fileOf streamId
            let temp = file + ".tmp"
            File.WriteAllText(temp, o.ToJsonString())
            File.Move(temp, file, true)

/// Ruční JSON kodeky událostí a snapshotů.
///
/// Formát událostí je kontrakt s daty na disku, proto se nepoužívá
/// automatická serializace typů: přejmenování případu v DU nesmí
/// tiše rozbít čtení starého logu.
module Bank.Serialization

open System
open System.Globalization
open System.Text.Encodings.Web
open System.Text.Json
open System.Text.Json.Nodes
open Bank.Domain
open Bank.EventStore
open Bank.Transfer

type Codec<'e> =
    { Encode: 'e -> string * JsonObject
      Decode: string -> JsonObject -> Result<'e, string> }

let private jsonObject (fields: (string * JsonNode) list) =
    let o = JsonObject()

    for name, value in fields do
        o[name] <- value

    o

let private str (value: string) : JsonNode = JsonValue.Create(value)
let private num (value: decimal) : JsonNode = JsonValue.Create(value)
let private int64Node (value: int64) : JsonNode = JsonValue.Create(value)
let private boolNode (value: bool) : JsonNode = JsonValue.Create(value)

let private field (o: JsonObject) (name: string) (read: JsonNode -> 'a) : Result<'a, string> =
    match o[name] with
    | null -> Error $"missing field '{name}'"
    | node ->
        try
            Ok(read node)
        with ex ->
            Error $"invalid field '{name}': {ex.Message}"

let private getString o name =
    field o name (fun n -> n.GetValue<string>())

let private getDecimal o name =
    field o name (fun n -> n.GetValue<decimal>())

let private getInt64 o name =
    field o name (fun n -> n.GetValue<int64>())

let private getBool o name =
    field o name (fun n -> n.GetValue<bool>())

let private getObject o name = field o name (fun n -> n.AsObject())
let private getArray o name = field o name (fun n -> n.AsArray())

/// Převede seznam výsledků na výsledek seznamu (první chyba vyhrává).
let private sequence (results: Result<'a, string> seq) : Result<'a list, string> =
    let folder acc r =
        match acc, r with
        | Ok xs, Ok x -> Ok(x :: xs)
        | Error e, _ -> Error e
        | _, Error e -> Error e

    results |> Seq.fold folder (Ok []) |> Result.map List.rev

// Události účtu --------------------------------------------------------

let encodeAccountEvent (event: AccountEvent) : string * JsonObject =
    match event with
    | AccountOpened owner -> "AccountOpened", jsonObject [ "owner", str owner ]
    | MoneyDeposited amount -> "MoneyDeposited", jsonObject [ "amount", num amount ]
    | MoneyWithdrawn amount -> "MoneyWithdrawn", jsonObject [ "amount", num amount ]
    | TransferDebited(TransferId transferId, AccountId target, amount) ->
        "TransferDebited", jsonObject [ "transferId", str transferId; "target", str target; "amount", num amount ]
    | TransferCredited(TransferId transferId, AccountId source, amount) ->
        "TransferCredited", jsonObject [ "transferId", str transferId; "source", str source; "amount", num amount ]
    | TransferRefunded(TransferId transferId, amount) ->
        "TransferRefunded", jsonObject [ "transferId", str transferId; "amount", num amount ]
    | AccountFrozen reason -> "AccountFrozen", jsonObject [ "reason", str reason ]
    | AccountUnfrozen -> "AccountUnfrozen", jsonObject []

let decodeAccountEvent (eventType: string) (data: JsonObject) : Result<AccountEvent, string> =
    match eventType with
    | "AccountOpened" -> getString data "owner" |> Result.map AccountOpened
    | "MoneyDeposited" -> getDecimal data "amount" |> Result.map MoneyDeposited
    | "MoneyWithdrawn" -> getDecimal data "amount" |> Result.map MoneyWithdrawn
    | "TransferDebited" ->
        result {
            let! transferId = getString data "transferId"
            let! target = getString data "target"
            let! amount = getDecimal data "amount"
            return TransferDebited(TransferId transferId, AccountId target, amount)
        }
    | "TransferCredited" ->
        result {
            let! transferId = getString data "transferId"
            let! source = getString data "source"
            let! amount = getDecimal data "amount"
            return TransferCredited(TransferId transferId, AccountId source, amount)
        }
    | "TransferRefunded" ->
        result {
            let! transferId = getString data "transferId"
            let! amount = getDecimal data "amount"
            return TransferRefunded(TransferId transferId, amount)
        }
    | "AccountFrozen" -> getString data "reason" |> Result.map AccountFrozen
    | "AccountUnfrozen" -> Ok AccountUnfrozen
    | other -> Error $"unknown account event type '{other}'"

let accountCodec: Codec<AccountEvent> =
    { Encode = encodeAccountEvent
      Decode = decodeAccountEvent }

// Události převodu ----------------------------------------------------

let encodeTransferEvent (event: TransferEvent) : string * JsonObject =
    match event with
    | TransferStarted info ->
        "TransferStarted",
        jsonObject
            [ "source", str (AccountId.value info.Source)
              "target", str (AccountId.value info.Target)
              "amount", num info.Amount ]
    | SourceDebited -> "SourceDebited", jsonObject []
    | TargetCredited -> "TargetCredited", jsonObject []
    | TransferCompleted -> "TransferCompleted", jsonObject []
    | TransferFailed reason -> "TransferFailed", jsonObject [ "reason", str reason ]
    | TransferCompensated reason -> "TransferCompensated", jsonObject [ "reason", str reason ]

let decodeTransferEvent (eventType: string) (data: JsonObject) : Result<TransferEvent, string> =
    match eventType with
    | "TransferStarted" ->
        result {
            let! source = getString data "source"
            let! target = getString data "target"
            let! amount = getDecimal data "amount"

            return
                TransferStarted
                    { Source = AccountId source
                      Target = AccountId target
                      Amount = amount }
        }
    | "SourceDebited" -> Ok SourceDebited
    | "TargetCredited" -> Ok TargetCredited
    | "TransferCompleted" -> Ok TransferCompleted
    | "TransferFailed" -> getString data "reason" |> Result.map TransferFailed
    | "TransferCompensated" -> getString data "reason" |> Result.map TransferCompensated
    | other -> Error $"unknown transfer event type '{other}'"

let transferCodec: Codec<TransferEvent> =
    { Encode = encodeTransferEvent
      Decode = decodeTransferEvent }

// Commit = jeden řádek JSON lines --------------------------------------

/// Čitelný výstup (diakritika a + v časech se neescapují).
let private lineOptions =
    JsonSerializerOptions(Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping)

/// Jeden zápis (i s více událostmi) je jeden řádek – při pádu uprostřed
/// zápisu se tak ztratí celý commit, nikdy jen jeho část.
let encodeCommit (codec: Codec<'e>) (events: RecordedEvent<'e> list) : string =
    let first = List.head events

    let items =
        events
        |> List.map (fun e ->
            let eventType, data = codec.Encode e.Event

            jsonObject
                [ "version", int64Node e.Version
                  "position", int64Node e.Position
                  "type", str eventType
                  "data", data ]
            :> JsonNode)

    let commit =
        jsonObject
            [ "stream", str first.StreamId
              "timestamp", str (first.Timestamp.ToString("O", CultureInfo.InvariantCulture))
              "events", JsonArray(Array.ofList items) ]

    commit.ToJsonString(lineOptions)

let decodeCommit (codec: Codec<'e>) (line: string) : Result<RecordedEvent<'e> list, string> =
    let parsed =
        try
            match JsonNode.Parse line with
            | :? JsonObject as o -> Ok o
            | _ -> Error "a commit must be a JSON object"
        with ex ->
            Error $"invalid JSON: {ex.Message}"

    result {
        let! commit = parsed
        let! streamId = getString commit "stream"
        let! timestampText = getString commit "timestamp"

        let! timestamp =
            match
                DateTimeOffset.TryParse(timestampText, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)
            with
            | true, value -> Ok value
            | false, _ -> Error $"invalid timestamp '{timestampText}'"

        let! items = getArray commit "events"

        return!
            items
            |> Seq.map (fun item ->
                result {
                    let! o =
                        match item with
                        | :? JsonObject as o -> Ok o
                        | _ -> Error "an event must be a JSON object"

                    let! version = getInt64 o "version"
                    let! position = getInt64 o "position"
                    let! eventType = getString o "type"
                    let! data = getObject o "data"
                    let! event = codec.Decode eventType data

                    return
                        { StreamId = streamId
                          Version = version
                          Position = position
                          Timestamp = timestamp
                          Event = event }
                })
            |> sequence
    }

// Snapshot stavu účtu ---------------------------------------------------

let encodeAccountState (state: AccountState) : JsonObject =
    match state with
    | NotOpened -> jsonObject [ "opened", boolNode false ]
    | Opened account ->
        let ids (set: Set<TransferId>) =
            JsonArray(set |> Seq.map (fun t -> str (TransferId.value t)) |> Array.ofSeq) :> JsonNode

        let debits =
            account.Debits
            |> Seq.map (fun kv ->
                jsonObject [ "transferId", str (TransferId.value kv.Key); "amount", num kv.Value ] :> JsonNode)
            |> Array.ofSeq

        jsonObject
            [ "opened", boolNode true
              "owner", str account.Owner
              "balance", num account.Balance
              "frozen", boolNode account.Frozen
              "debits", JsonArray(debits)
              "refunded", ids account.Refunded
              "credited", ids account.Credited ]

let decodeAccountState (o: JsonObject) : Result<AccountState, string> =
    let transferIds (array: JsonArray) =
        array
        |> Seq.map (fun n ->
            try
                Ok(TransferId(n.GetValue<string>()))
            with ex ->
                Error ex.Message)
        |> sequence
        |> Result.map Set.ofList

    result {
        let! opened = getBool o "opened"

        if not opened then
            return NotOpened
        else
            let! owner = getString o "owner"
            let! balance = getDecimal o "balance"
            let! frozen = getBool o "frozen"
            let! debitsArray = getArray o "debits"

            let! debits =
                debitsArray
                |> Seq.map (fun n ->
                    result {
                        let d = n.AsObject()
                        let! transferId = getString d "transferId"
                        let! amount = getDecimal d "amount"
                        return TransferId transferId, amount
                    })
                |> sequence

            let! refunded = getArray o "refunded" |> Result.bind transferIds
            let! credited = getArray o "credited" |> Result.bind transferIds

            return
                Opened
                    { Owner = owner
                      Balance = balance
                      Frozen = frozen
                      Debits = Map.ofList debits
                      Refunded = refunded
                      Credited = credited }
    }

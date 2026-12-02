/// FsCheck generátory a pomocné funkce sdílené testy.
module Bank.Tests.Generators

open System
open System.IO
open FsCheck
open FsCheck.FSharp
open Bank.Domain
open Bank.Transfer

/// Kladná částka s nejvýš dvěma desetinnými místy.
let amount: Gen<decimal> =
    Gen.choose (1, 500_000) |> Gen.map (fun cents -> decimal cents / 100m)

/// Částka, která může být i neplatná (nula, záporná, tři desetinná místa).
let anyAmount: Gen<decimal> =
    Gen.frequency [ 8, amount; 1, Gen.elements [ 0m; -5m; 0.001m; 12.345m ] ]

let text: Gen<string> =
    Gen.elements [ "Alice"; "Bob"; "Řehoř Žluťoučký"; "ATM \"centrum\""; "a\nb"; "x" ]

let accountId: Gen<AccountId> =
    Gen.elements [ "a1"; "b2"; "c3"; "d4" ] |> Gen.map AccountId

let transferId: Gen<TransferId> =
    Gen.choose (1, 50) |> Gen.map (fun n -> TransferId $"t{n}")

let accountEvent: Gen<AccountEvent> =
    Gen.oneof
        [ text |> Gen.map AccountOpened
          amount |> Gen.map MoneyDeposited
          amount |> Gen.map MoneyWithdrawn
          Gen.map3 (fun t a m -> TransferDebited(t, a, m)) transferId accountId amount
          Gen.map3 (fun t a m -> TransferCredited(t, a, m)) transferId accountId amount
          Gen.map2 (fun t m -> TransferRefunded(t, m)) transferId amount
          text |> Gen.map AccountFrozen
          Gen.constant AccountUnfrozen ]

let transferEvent: Gen<TransferEvent> =
    Gen.oneof
        [ Gen.map3 (fun s t a -> TransferStarted { Source = s; Target = t; Amount = a }) accountId accountId amount
          Gen.elements [ SourceDebited; TargetCredited; TransferCompleted ]
          text |> Gen.map TransferFailed
          text |> Gen.map TransferCompensated ]

/// Příkaz nad jedním účtem (včetně takových, které agregát odmítne).
let accountCommand: Gen<AccountCommand> =
    Gen.frequency
        [ 1, text |> Gen.map OpenAccount
          5, anyAmount |> Gen.map Deposit
          4, anyAmount |> Gen.map Withdraw
          2, Gen.map3 (fun t a m -> DebitForTransfer(t, a, m)) transferId accountId anyAmount
          2, Gen.map3 (fun t a m -> CreditFromTransfer(t, a, m)) transferId accountId anyAmount
          1, transferId |> Gen.map RefundTransfer
          1, text |> Gen.map Freeze
          1, Gen.constant Unfreeze ]

/// Dočasný adresář, smazaný po skončení testu.
type TempDir() =
    let path =
        Path.Combine(Path.GetTempPath(), "bank-tests-" + Guid.NewGuid().ToString("N"))

    do Directory.CreateDirectory path |> ignore
    member _.Path = path
    member _.File(name: string) = Path.Combine(path, name)

    interface IDisposable with
        member _.Dispose() =
            try
                Directory.Delete(path, true)
            with _ ->
                ()

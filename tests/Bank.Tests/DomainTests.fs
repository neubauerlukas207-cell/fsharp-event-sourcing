/// Given–when–then nad událostmi: dané události v historii, příkaz,
/// očekávané nové události (nebo chyba).
module Bank.Tests.DomainTests

open Expecto
open Bank.Domain

let Given (events: AccountEvent list) = Account.fold events

let When (command: AccountCommand) (state: AccountState) = Account.decide command state

let Then (expected: AccountEvent list) (actual: Result<AccountEvent list, DomainError>) =
    Expect.equal actual (Ok expected) "unexpected outcome"

let ThenFails (expected: DomainError) (actual: Result<AccountEvent list, DomainError>) =
    Expect.equal actual (Error expected) "unexpected outcome"

let opened = AccountOpened "Alice"
let t1 = TransferId "t1"
let other = AccountId "other"

[<Tests>]
let tests =
    testList
        "Account aggregate"
        [ testList
              "opening"
              [ testCase "opens a new account with a trimmed owner"
                <| fun () -> Given [] |> When(OpenAccount "  Alice ") |> Then [ AccountOpened "Alice" ]

                testCase "rejects an empty owner"
                <| fun () -> Given [] |> When(OpenAccount "   ") |> ThenFails InvalidOwner

                testCase "cannot open twice"
                <| fun () -> Given [ opened ] |> When(OpenAccount "Bob") |> ThenFails AccountAlreadyOpened

                testCase "commands on a missing account fail"
                <| fun () -> Given [] |> When(Deposit 10m) |> ThenFails AccountNotOpened ]

          testList
              "deposits and withdrawals"
              [ testCase "deposit"
                <| fun () -> Given [ opened ] |> When(Deposit 100m) |> Then [ MoneyDeposited 100m ]

                testCase "withdraw within the balance"
                <| fun () ->
                    Given [ opened; MoneyDeposited 100m ]
                    |> When(Withdraw 100m)
                    |> Then [ MoneyWithdrawn 100m ]

                testCase "cannot overdraw"
                <| fun () ->
                    Given [ opened; MoneyDeposited 50m; MoneyWithdrawn 20m ]
                    |> When(Withdraw 30.01m)
                    |> ThenFails(InsufficientFunds(30m, 30.01m))

                testCase "amount must be positive"
                <| fun () ->
                    Given [ opened ] |> When(Deposit 0m) |> ThenFails(InvalidAmount 0m)
                    Given [ opened ] |> When(Deposit -1m) |> ThenFails(InvalidAmount -1m)

                testCase "amount has at most two decimal places"
                <| fun () ->
                    Given [ opened ] |> When(Deposit 0.005m) |> ThenFails(InvalidAmount 0.005m)
                    Given [ opened ] |> When(Deposit 0.05m) |> Then [ MoneyDeposited 0.05m ]

                testCase "amount has an upper limit"
                <| fun () ->
                    Given [ opened ]
                    |> When(Deposit(Account.MaxAmount + 1m))
                    |> ThenFails(InvalidAmount(Account.MaxAmount + 1m)) ]

          testList
              "freezing"
              [ testCase "frozen account rejects deposits and withdrawals"
                <| fun () ->
                    let history = [ opened; MoneyDeposited 10m; AccountFrozen "fraud check" ]
                    Given history |> When(Deposit 1m) |> ThenFails AccountIsFrozen
                    Given history |> When(Withdraw 1m) |> ThenFails AccountIsFrozen

                testCase "cannot freeze twice, cannot unfreeze an active account"
                <| fun () ->
                    Given [ opened; AccountFrozen "x" ]
                    |> When(Freeze "y")
                    |> ThenFails AccountAlreadyFrozen

                    Given [ opened ] |> When Unfreeze |> ThenFails AccountNotFrozen

                testCase "unfrozen account works again"
                <| fun () ->
                    Given [ opened; AccountFrozen "x"; AccountUnfrozen ]
                    |> When(Deposit 5m)
                    |> Then [ MoneyDeposited 5m ] ]

          testList
              "transfer steps"
              [ testCase "debit checks the balance"
                <| fun () ->
                    Given [ opened; MoneyDeposited 10m ]
                    |> When(DebitForTransfer(t1, other, 11m))
                    |> ThenFails(InsufficientFunds(10m, 11m))

                testCase "debit is idempotent per transfer"
                <| fun () ->
                    Given [ opened; MoneyDeposited 10m; TransferDebited(t1, other, 5m) ]
                    |> When(DebitForTransfer(t1, other, 5m))
                    |> Then []

                testCase "credit is idempotent per transfer"
                <| fun () ->
                    Given [ opened; TransferCredited(t1, other, 5m) ]
                    |> When(CreditFromTransfer(t1, other, 5m))
                    |> Then []

                testCase "credit to a frozen account fails"
                <| fun () ->
                    Given [ opened; AccountFrozen "x" ]
                    |> When(CreditFromTransfer(t1, other, 5m))
                    |> ThenFails AccountIsFrozen

                testCase "refund returns the debited amount, even on a frozen account"
                <| fun () ->
                    Given
                        [ opened
                          MoneyDeposited 10m
                          TransferDebited(t1, other, 7m)
                          AccountFrozen "x" ]
                    |> When(RefundTransfer t1)
                    |> Then [ TransferRefunded(t1, 7m) ]

                testCase "refund happens at most once"
                <| fun () ->
                    Given
                        [ opened
                          MoneyDeposited 10m
                          TransferDebited(t1, other, 7m)
                          TransferRefunded(t1, 7m) ]
                    |> When(RefundTransfer t1)
                    |> Then []

                testCase "refund of an unknown transfer fails"
                <| fun () -> Given [ opened ] |> When(RefundTransfer t1) |> ThenFails(UnknownTransfer t1) ]

          testList
              "evolve"
              [ testCase "state is the fold of the history"
                <| fun () ->
                    let state =
                        Given
                            [ opened
                              MoneyDeposited 100m
                              MoneyWithdrawn 30m
                              TransferDebited(t1, other, 20m)
                              TransferRefunded(t1, 20m)
                              TransferCredited(TransferId "t2", other, 5m)
                              AccountFrozen "x" ]

                    match state with
                    | Opened account ->
                        Expect.equal account.Balance 75m "balance"
                        Expect.isTrue account.Frozen "frozen"
                        Expect.equal account.Debits (Map.ofList [ t1, 20m ]) "debits"
                        Expect.equal account.Refunded (Set.ofList [ t1 ]) "refunded"
                    | NotOpened -> failtest "the account should be opened" ] ]

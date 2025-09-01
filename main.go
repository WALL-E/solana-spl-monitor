// Project: solana-spl-monitor
// File:    main.go
package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/signal"
	"reflect"
	"syscall"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/token"
	"github.com/gagliardetto/solana-go/rpc"
	ws "github.com/gagliardetto/solana-go/rpc/ws"
)

// main is the program's entry point
func main() {
	// --- Configuration ---
	// As of September 2025, from our location in Taiwan, we connect to Solana mainnet.
	wssURL := "wss://api.mainnet-beta.solana.com"
	rpcURL := "https://api.mainnet-beta.com"
	token2022ProgramID := solana.Token2022ProgramID

	// Read target mint from env $TARGET_MINT or first CLI arg to avoid panics on invalid placeholder.
	var targetMintAddress solana.PublicKey
	mintArg := os.Getenv("TARGET_MINT")
	if mintArg == "" && len(os.Args) > 1 {
		mintArg = os.Args[1]
	}
	if mintArg == "" {
		fmt.Println("Error: please set the target mint via TARGET_MINT environment variable or pass it as the first argument.")
		return
	}
	var err error
	targetMintAddress, err = solana.PublicKeyFromBase58(mintArg)
	if err != nil {
		fmt.Printf("Error: invalid mint address '%s': %v\n", mintArg, err)
		return
	}

	fmt.Printf("🚀 Starting monitor...\n")
	fmt.Printf("🎯 Monitoring Mint: %s\n", targetMintAddress)
	fmt.Printf("🔌 RPC Endpoint: %s\n", rpcURL)

	// --- Initialization ---
	rpcClient := rpc.New(rpcURL)

	wsClient, err := ws.Connect(context.Background(), wssURL)
	if err != nil {
		panic(fmt.Sprintf("❌ Could not connect to WebSocket: %v", err))
	}

	// --- Subscription & Processing ---
	sub, err := wsClient.LogsSubscribeMentions(token2022ProgramID, rpc.CommitmentFinalized)
	if err != nil {
		panic(fmt.Sprintf("❌ Could not subscribe to logs: %v", err))
	}
	defer sub.Unsubscribe()

	fmt.Println("✅ Successfully subscribed to Token-2022 program logs. Waiting for transactions...")
	done := make(chan os.Signal, 1)
	signal.Notify(done, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		for {
			got, err := sub.Recv(context.Background())
			if err != nil {
				fmt.Printf("🔴 Error receiving log: %v\n", err)
				close(done)
				return
			}
			if got == nil {
				continue
			}

			signature := got.Value.Signature
			fmt.Printf("📬 Potential transaction detected, signature: %s\n", signature)
			go processTransaction(rpcClient, signature, targetMintAddress)
		}
	}()

	<-done
	fmt.Println("\n🛑 Shutting down...")
}

func processTransaction(client *rpc.Client, sig solana.Signature, targetMint solana.PublicKey) {
	version := uint64(0)
	out, err := client.GetTransaction(
		context.Background(),
		sig,
		&rpc.GetTransactionOpts{
			Commitment:                     rpc.CommitmentFinalized,
			MaxSupportedTransactionVersion: &version,
		},
	)
	if err != nil || out == nil {
		return
	}

	// CORRECTED: The `GetTransaction` helper is gone. We must manually decode the raw transaction.
	// The raw transaction byte slice is at `out.Transaction.Transaction`.
	if out.Transaction == nil {
		return
	}

	tx, err := extractTxFromEnvelope(out.Transaction)
	if err != nil {
		fmt.Printf("  [%s] Unsupported transaction envelope structure: %v\n", sig, err)
		return
	}

	isRelated := false
	for _, instruction := range tx.Message.Instructions {
		programID := tx.Message.AccountKeys[instruction.ProgramIDIndex]
		if programID.Equals(solana.Token2022ProgramID) {
			for _, accountIndex := range instruction.Accounts {
				accountPubKey := tx.Message.AccountKeys[accountIndex]
				if accountPubKey.Equals(targetMint) {
					isRelated = true
					break
				}
			}
		}
		if isRelated {
			break
		}
	}

	if !isRelated {
		return
	}

	fmt.Printf("\n================================================================\n")
	fmt.Printf("✅ Found transaction related to target mint!\n")
	fmt.Printf("  Signature: %s\n", sig)

	if out.BlockTime != nil {
		blockTime := time.Unix(int64(*out.BlockTime), 0)
		fmt.Printf("  Timestamp: %s\n", blockTime.Format(time.RFC3339))
	}

	fmt.Printf("  Slot: %d\n", out.Slot)

	feeInSol := float64(out.Meta.Fee) / float64(solana.LAMPORTS_PER_SOL)
	fmt.Printf("  Fee: %.9f SOL\n", feeInSol)

	if len(tx.Message.AccountKeys) > 0 {
		fmt.Printf("  Fee Payer: %s\n", tx.Message.AccountKeys[0])
	}

	fmt.Println("--- Instruction Details ---")

	// CORRECTED: The method to get all account metas for a message is now `GetAccountMetaList`.
	allMetas := make([]*solana.AccountMeta, len(tx.Message.AccountKeys))
	for i, key := range tx.Message.AccountKeys {
		isSigner := false
		isWritable := false
		if i < int(tx.Message.Header.NumRequiredSignatures) {
			isSigner = true
		}
		if i >= int(tx.Message.Header.NumRequiredSignatures) && i < int(tx.Message.Header.NumRequiredSignatures)+int(tx.Message.Header.NumReadonlySignedAccounts) {
			isWritable = true
		}
		allMetas[i] = &solana.AccountMeta{
			PublicKey:  key,
			IsSigner:   isSigner,
			IsWritable: isWritable,
		}
	}

	for i, instruction := range tx.Message.Instructions {
		programID := tx.Message.AccountKeys[instruction.ProgramIDIndex]
		if !programID.Equals(solana.Token2022ProgramID) {
			continue
		}

		instAccounts := make([]*solana.AccountMeta, len(instruction.Accounts))
		for i, accountIndex := range instruction.Accounts {
			instAccounts[i] = allMetas[accountIndex]
		}

		decoded, err := token.DecodeInstruction(instAccounts, instruction.Data)
		if err != nil {
			continue
		}

		fmt.Printf("  Instruction #%d:\n", i)

		switch inst := decoded.Impl.(type) {
		case *token.TransferChecked:
			if len(instAccounts) < 3 {
				continue
			}
			sourceKey := instAccounts[0].PublicKey
			destKey := instAccounts[2].PublicKey

			if inst.Amount == nil || inst.Decimals == nil {
				continue
			}
			amount := float64(*inst.Amount) / math.Pow10(int(*inst.Decimals))

			fmt.Printf("    Type: TransferChecked\n")
			fmt.Printf("    Source: %s\n", sourceKey)
			fmt.Printf("    Destination: %s\n", destKey)
			fmt.Printf("    Amount: %f\n", amount)

		case *token.MintToChecked:
			if len(instAccounts) < 2 {
				continue
			}
			mintToKey := instAccounts[1].PublicKey
			if inst.Amount == nil || inst.Decimals == nil {
				continue
			}
			amount := float64(*inst.Amount) / math.Pow10(int(*inst.Decimals))

			fmt.Printf("    Type: MintToChecked\n")
			fmt.Printf("    Mint To: %s\n", mintToKey)
			fmt.Printf("    Amount: %f\n", amount)

		default:
			fmt.Printf("    Type: %T (not fully parsed)\n", inst)
		}
	}
	fmt.Printf("================================================================\n\n")
}

// Add helper below processTransaction (or anywhere in the file)
func extractTxFromEnvelope(env interface{}) (*solana.Transaction, error) {
	if env == nil {
		return nil, fmt.Errorf("nil envelope")
	}
	rv := reflect.ValueOf(env)
	if rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil, fmt.Errorf("nil pointer envelope")
		}
		rv = rv.Elem()
	}

	// Recursive search for a struct that has exported Message and Signatures fields.
	var search func(v reflect.Value) (*solana.Transaction, bool)
	search = func(v reflect.Value) (*solana.Transaction, bool) {
		if !v.IsValid() {
			return nil, false
		}
		// Unwrap interfaces/pointers
		for v.Kind() == reflect.Interface || v.Kind() == reflect.Ptr {
			if v.IsNil() {
				return nil, false
			}
			v = v.Elem()
		}

		if v.Kind() == reflect.Struct {
			// Try direct fields
			fm := v.FieldByName("Message")
			fs := v.FieldByName("Signatures")
			if fm.IsValid() && fs.IsValid() && fm.CanInterface() && fs.CanInterface() {
				if msg, ok := fm.Interface().(solana.Message); ok {
					if sigs, ok2 := fs.Interface().([]solana.Signature); ok2 {
						return &solana.Transaction{
							Message:    msg,
							Signatures: sigs,
						}, true
					}
				}
			}

			// Recurse into fields
			for i := 0; i < v.NumField(); i++ {
				f := v.Field(i)
				if !f.IsValid() {
					continue
				}
				if tx, ok := search(f); ok {
					return tx, true
				}
			}
		}

		return nil, false
	}

	if tx, ok := search(rv); ok {
		return tx, nil
	}
	return nil, fmt.Errorf("could not locate Message + Signatures in envelope (type: %T)", env)
}

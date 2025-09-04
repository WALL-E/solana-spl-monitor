// Project: solana-spl-monitor
// File:    main.go
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/big"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"syscall"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/token"
	"github.com/gagliardetto/solana-go/rpc"
	ws "github.com/gagliardetto/solana-go/rpc/ws"
	"github.com/mr-tron/base58"
)

// main is the program's entry point
func main() {
	// --- Configuration ---
	// As of September 2025, from our location in Taiwan, we connect to Solana mainnet.
	// wssURL := "wss://api.mainnet-beta.solana.com"
	wssURL := "wss://mainnet.helius-rpc.com/?api-key=ac0bba69-d779-429b-b74a-0aa954705bdb"
	// use official mainnet RPC host
	// rpcURL := "https://api.mainnet-beta.solana.com"
	rpcURL := "https://mainnet.helius-rpc.com/?api-key=ac0bba69-d779-429b-b74a-0aa954705bdb"

	// parse flags
	var debugTx string
	flag.StringVar(&debugTx, "debug", "", "transaction signature to fetch, print and exit")
	flag.Parse()

	// Read target mint from env $TARGET_MINT or first CLI arg to avoid panics on invalid placeholder.
	var targetMintAddress solana.PublicKey
	mintArg := os.Getenv("TARGET_MINT")
	if mintArg == "" && len(flag.Args()) > 0 {
		mintArg = flag.Args()[0]
	}
	if mintArg == "" {
		// allow debug mode without a target mint
		if debugTx == "" {
			fmt.Println("Error: please set the target mint via TARGET_MINT environment variable or pass it as the first argument.")
			return
		}
	} else {
		var err error
		targetMintAddress, err = solana.PublicKeyFromBase58(mintArg)
		if err != nil {
			fmt.Printf("Error: invalid mint address '%s': %v\n", mintArg, err)
			return
		}
		fmt.Printf("🎯 Monitoring Mint: %s\n", targetMintAddress)
	}

	fmt.Printf("🚀 Starting monitor...\n")
	fmt.Printf("🔌 RPC Endpoint: %s\n", rpcURL)

	// --- Initialization ---
	rpcClient := rpc.New(rpcURL)

	wsClient, err := ws.Connect(context.Background(), wssURL)
	if err != nil {
		panic(fmt.Sprintf("❌ Could not connect to WebSocket: %v", err))
	}

	// If debug flag provided, fetch and print the transaction then exit.
	if debugTx != "" {
		// sanitize signature string (trim whitespace and common trailing punctuation)
		sigStr := strings.TrimSpace(debugTx)
		sigStr = strings.Trim(sigStr, ".,;")
		if sigStr == "" {
			fmt.Println("Error: empty debug signature after sanitization")
			return
		}
		parsedSig, serr := solana.SignatureFromBase58(sigStr)
		if serr != nil {
			fmt.Printf("Error: invalid debug signature '%s': %v\n", sigStr, serr)
			return
		}

		// If no target mint was provided, pass zero PublicKey to indicate debug/no-filter mode.
		fmt.Printf("🔎 Debug: fetching transaction %s ...\n", parsedSig.String())
		processTransaction(rpcClient, parsedSig, targetMintAddress)
		fmt.Println("🔚 Debug complete.")
		return
	}

	// --- Subscription & Processing ---
	// subscribe both SPL Token v1 and Token-2022 program logs to avoid missing txs
	pids := []solana.PublicKey{solana.TokenProgramID, solana.Token2022ProgramID}
	fmt.Println("✅ Subscribing to token program logs (v1 + token-2022)...")
	done := make(chan os.Signal, 1)
	signal.Notify(done, syscall.SIGINT, syscall.SIGTERM)

	for _, pid := range pids {
		sub, err := wsClient.LogsSubscribeMentions(pid, rpc.CommitmentFinalized)
		if err != nil {
			panic(fmt.Sprintf("❌ Could not subscribe to logs for %s: %v", pid, err))
		}
		// keep reference to avoid GC; unsubscribe on exit
		go func(s *ws.LogSubscription, pid solana.PublicKey) {
			defer s.Unsubscribe()
			for {
				got, err := s.Recv(context.Background())
				if err != nil {
					fmt.Printf("🔴 Error receiving log (pid %s): %v\n", pid, err)
					close(done)
					return
				}
				if got == nil {
					continue
				}

				// Extract signature robustly (works across envelope shapes)
				signature := ""
				rv := reflect.ValueOf(got)
				for rv.Kind() == reflect.Ptr || rv.Kind() == reflect.Interface {
					if rv.IsNil() {
						break
					}
					rv = rv.Elem()
				}
				if rv.IsValid() && rv.Kind() == reflect.Struct {
					if fv := rv.FieldByName("Value"); fv.IsValid() {
						vv := fv
						for vv.Kind() == reflect.Ptr || vv.Kind() == reflect.Interface {
							if vv.IsNil() {
								break
							}
							vv = vv.Elem()
						}
						if vv.IsValid() && vv.Kind() == reflect.Struct {
							if sf := vv.FieldByName("Signature"); sf.IsValid() && sf.CanInterface() {
								signature = fmt.Sprintf("%v", sf.Interface())
							}
						}
					}
				}
				if signature == "" {
					fmt.Printf("🔶 Unknown log notification shape (%T), skipping\n", got)
					continue
				}

				// sanitize signature string (trim whitespace and common trailing punctuation)
				sigStr := strings.TrimSpace(signature)
				sigStr = strings.Trim(sigStr, ".,;")
				if sigStr == "" {
					continue
				}
				fmt.Printf("📬 Potential transaction detected (program: %s), signature: %s\n", pid, sigStr)
				parsedSig, serr := solana.SignatureFromBase58(sigStr)
				if serr != nil {
					fmt.Printf("🔶 Invalid signature string '%s' (sanitized: '%s'): %v\n", signature, sigStr, serr)
					continue
				}
				go processTransaction(rpcClient, parsedSig, targetMintAddress)
			}
		}(sub, pid)
	}
	fmt.Println("✅ Successfully subscribed. Waiting for transactions...")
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

	if out.Transaction == nil {
		return
	}

	tx, err := extractTxFromEnvelope(out.Transaction)
	if err != nil {
		// Fallback: try to parse the JSON-shaped "transaction" (signatures + message as plain strings)
		// into a lightweight struct and proceed using that data.
		type instrJSON struct {
			ProgramIDIndex int    `json:"programIdIndex"`
			Accounts       []int  `json:"accounts"`
			Data           string `json:"data"`
		}
		var rpcTx struct {
			Signatures []string `json:"signatures"`
			Message    struct {
				AccountKeys []string `json:"accountKeys"`
				Header      struct {
					NumRequiredSignatures       int `json:"numRequiredSignatures"`
					NumReadonlySignedAccounts   int `json:"numReadonlySignedAccounts"`
					NumReadonlyUnsignedAccounts int `json:"numReadonlyUnsignedAccounts"`
				} `json:"header"`
				RecentBlockhash string      `json:"recentBlockhash"`
				Instructions    []instrJSON `json:"instructions"`
			} `json:"message"`
		}

		// marshal then unmarshal to the lightweight JSON struct
		b, merr := json.Marshal(out.Transaction)
		if merr != nil {
			fmt.Printf("  [%s] Unsupported transaction envelope structure: %v\n", sig, err)
			return
		}
		if uerr := json.Unmarshal(b, &rpcTx); uerr != nil {
			// if we still fail, print JSON for debugging and return
			fmt.Printf("  [%s] Unsupported transaction envelope structure: %v\n", sig, err)
			fmt.Printf("  ====== Full GetTransaction result JSON ======\n%s\n  ====== End JSON ======\n", string(b))
			return
		}

		// build account keys
		accountKeys := make([]solana.PublicKey, len(rpcTx.Message.AccountKeys))
		for i, s := range rpcTx.Message.AccountKeys {
			pk, perr := solana.PublicKeyFromBase58(s)
			if perr != nil {
				fmt.Printf("  [%s] invalid account key '%s': %v\n", sig, s, perr)
				return
			}
			accountKeys[i] = pk
		}

		// build signatures (as strings for printing; parse when needed)
		signatures := rpcTx.Signatures

		// determine if tx is related to target mint (instructions + pre/post token balances)
		isRelated := false
		for _, instruction := range rpcTx.Message.Instructions {
			for _, ai := range instruction.Accounts {
				if ai >= 0 && ai < len(accountKeys) && accountKeys[ai].Equals(targetMint) {
					isRelated = true
					break
				}
			}
			if isRelated {
				break
			}
			// also check program id
			if instruction.ProgramIDIndex >= 0 && instruction.ProgramIDIndex < len(accountKeys) {
				if accountKeys[instruction.ProgramIDIndex].Equals(targetMint) {
					isRelated = true
					break
				}
			}
		}
		// check token balance changes in out.Meta (typed)
		if !isRelated && out.Meta != nil {
			for _, tb := range out.Meta.PreTokenBalances {
				if tb.Mint.Equals(targetMint) {
					isRelated = true
					break
				}
			}
		}
		if !isRelated && out.Meta != nil {
			for _, tb := range out.Meta.PostTokenBalances {
				if tb.Mint.Equals(targetMint) {
					isRelated = true
					break
				}
			}
		}
		if !isRelated {
			return
		}

		// --- Print transaction info using rpcTx + out.Meta ---
		fmt.Printf("\n================================================================\n")
		fmt.Printf("✅ Found transaction related to target mint!\n")
		if len(signatures) > 0 {
			fmt.Printf("  Signature: %s\n", signatures[0])
		} else {
			fmt.Printf("  Signature: %s\n", sig.String())
		}

		// Timestamp and slot
		if out.BlockTime != nil {
			blockTime := time.Unix(int64(*out.BlockTime), 0)
			fmt.Printf("  Timestamp: %s\n", blockTime.Format(time.RFC3339))
		}
		fmt.Printf("  Slot: %d\n", out.Slot)

		// Fee
		if out.Meta != nil {
			feeInSol := float64(out.Meta.Fee) / float64(solana.LAMPORTS_PER_SOL)
			fmt.Printf("  Fee: %.9f SOL\n", feeInSol)
		}

		// Balances
		if out.Meta != nil {
			if len(out.Meta.PreBalances) > 0 {
				fmt.Printf("  PreBalances: %v\n", out.Meta.PreBalances)
			}
			if len(out.Meta.PostBalances) > 0 {
				fmt.Printf("  PostBalances: %v\n", out.Meta.PostBalances)
			}

			// Print human-readable token balances and deltas
			printTokenBalances("PreTokenBalances", out.Meta.PreTokenBalances)
			printTokenBalances("PostTokenBalances", out.Meta.PostTokenBalances)

			// compute and print token balance deltas by accountIndex
			if len(out.Meta.PreTokenBalances) > 0 || len(out.Meta.PostTokenBalances) > 0 {
				preMap := buildTokenBalanceMap(out.Meta.PreTokenBalances)
				postMap := buildTokenBalanceMap(out.Meta.PostTokenBalances)
				if len(preMap) > 0 || len(postMap) > 0 {
					fmt.Println("  Token balance changes (accountIndex -> delta):")
					seen := make(map[int]struct{})
					for k := range preMap {
						seen[k] = struct{}{}
					}
					for k := range postMap {
						seen[k] = struct{}{}
					}
					for idx := range seen {
						pre := preMap[idx]
						post := postMap[idx]
						if pre == nil && post == nil {
							continue
						}
						if pre == nil {
							fmt.Printf("    acctIdx=%d delta=+%s\n", idx, post.String())
							continue
						}
						if post == nil {
							fmt.Printf("    acctIdx=%d delta=- %s\n", idx, pre.String())
							continue
						}
						diff := new(big.Int).Sub(post, pre)
						sign := ""
						if diff.Sign() > 0 {
							sign = "+"
						}
						fmt.Printf("    acctIdx=%d delta=%s%s\n", idx, sign, diff.String())
					}
				}
			}
		}

		// Build account metas (using header info from rpcTx)
		header := rpcTx.Message.Header
		allMetas := make([]*solana.AccountMeta, len(accountKeys))
		totalAccounts := len(accountKeys)
		for i, key := range accountKeys {
			isSigner := i < int(header.NumRequiredSignatures)
			var isWritable bool
			if isSigner {
				writeableSignedCount := int(header.NumRequiredSignatures) - int(header.NumReadonlySignedAccounts)
				isWritable = i < writeableSignedCount
			} else {
				writeableUnsignedCount := totalAccounts - int(header.NumReadonlyUnsignedAccounts)
				isWritable = i < writeableUnsignedCount
			}
			allMetas[i] = &solana.AccountMeta{
				PublicKey:  key,
				IsSigner:   isSigner,
				IsWritable: isWritable,
			}
		}

		// Print account metas
		fmt.Println("  Accounts:")
		for i, m := range allMetas {
			fmt.Printf("    [%02d] %s signer=%v writable=%v\n", i, m.PublicKey, m.IsSigner, m.IsWritable)
		}

		// Logs from out.Meta
		if out.Meta != nil && len(out.Meta.LogMessages) > 0 {
			fmt.Println("  Log Messages:")
			for _, lm := range out.Meta.LogMessages {
				fmt.Printf("    %s\n", lm)
			}
		}

		// Inner instructions (if present)
		if out.Meta != nil && len(out.Meta.InnerInstructions) > 0 {
			fmt.Println("  Inner Instructions:")
			for _, inner := range out.Meta.InnerInstructions {
				fmt.Printf("    Parent Instruction Index: %d\n", inner.Index)
				for _, innInst := range inner.Instructions {
					// safe program id lookup (uint16 -> int)
					pidIdx := int(innInst.ProgramIDIndex)
					pidStr := fmt.Sprintf("invalid-program-index(%d)", pidIdx)
					if pidIdx >= 0 && pidIdx < len(tx.Message.AccountKeys) {
						pidStr = tx.Message.AccountKeys[pidIdx].String()
					}

					// safely map account indices to strings
					acctStrs := make([]string, len(innInst.Accounts))
					for i, ai := range innInst.Accounts {
						aiIdx := int(ai)
						if aiIdx >= 0 && aiIdx < len(tx.Message.AccountKeys) {
							acctStrs[i] = tx.Message.AccountKeys[aiIdx].String()
						} else {
							acctStrs[i] = fmt.Sprintf("idx=%d(out-of-range)", aiIdx)
						}
					}

					// safe data handling
					dataHex := ""
					if innInst.Data != nil {
						dataHex = hex.EncodeToString(innInst.Data)
					}

					fmt.Printf("      Program: %s Accounts: %v Data(hex): %s\n", pidStr, acctStrs, dataHex)
				}
			}
		}

		fmt.Println("--- Instruction Details ---")
		for idx, instruction := range rpcTx.Message.Instructions {
			programID := solana.PublicKey{}
			if instruction.ProgramIDIndex >= 0 && instruction.ProgramIDIndex < len(accountKeys) {
				programID = accountKeys[instruction.ProgramIDIndex]
			}
			fmt.Printf("  Instruction #%d (program: %s):\n", idx, programID)

			// print involved accounts for this instruction
			for j, acctIndex := range instruction.Accounts {
				var am *solana.AccountMeta
				if acctIndex >= 0 && acctIndex < len(allMetas) {
					am = allMetas[acctIndex]
					fmt.Printf("    acct[%02d] idx=%02d %s signer=%v writable=%v\n", j, acctIndex, am.PublicKey, am.IsSigner, am.IsWritable)
				} else {
					fmt.Printf("    acct[%02d] idx=%02d (out of range)\n", j, acctIndex)
				}
			}

			// decode raw data (base58 in RPC JSON)
			dataBytes := []byte{}
			if instruction.Data != "" {
				if db, derr := base58.Decode(instruction.Data); derr == nil {
					dataBytes = db
				} else {
					// fallback: try base64 (rare)
					fmt.Printf("    Warning: failed base58 decode for instruction data: %v\n", derr)
				}
			}
			fmt.Printf("    Raw Data (hex): %s\n", hex.EncodeToString(dataBytes))

			// If token program instruction, attempt decode
			if programID.Equals(solana.TokenProgramID) || programID.Equals(solana.Token2022ProgramID) {
				instAccounts := make([]*solana.AccountMeta, len(instruction.Accounts))
				for k, ai := range instruction.Accounts {
					aiIdx := int(ai)
					if aiIdx >= 0 && aiIdx < len(allMetas) {
						instAccounts[k] = allMetas[aiIdx]
					} else {
						instAccounts[k] = &solana.AccountMeta{PublicKey: solana.PublicKey{}}
					}
				}
				// safe data bytes (instruction.Data is []byte)
				dataBytes := instruction.Data
				if dataBytes == nil {
					dataBytes = []byte{}
				}
				decoded, derr := token.DecodeInstruction(instAccounts, dataBytes)
				if derr != nil {
					fmt.Printf("    token decode error: %v\n", derr)
					continue
				}
				switch inst := decoded.Impl.(type) {
				case *token.TransferChecked:
					if len(instAccounts) >= 3 && inst.Amount != nil && inst.Decimals != nil {
						src := instAccounts[0].PublicKey
						dst := instAccounts[2].PublicKey
						amount := float64(*inst.Amount) / math.Pow10(int(*inst.Decimals))
						authorityStr := "unknown"
						// try reflection for Authority
						rv := reflect.ValueOf(inst)
						if rv.Kind() == reflect.Ptr {
							rv = rv.Elem()
						}
						if fv := rv.FieldByName("Authority"); fv.IsValid() && fv.CanInterface() {
							switch v := fv.Interface().(type) {
							case solana.PublicKey:
								authorityStr = v.String()
							case *solana.PublicKey:
								if v != nil {
									authorityStr = v.String()
								}
							case string:
								authorityStr = v
							default:
								authorityStr = fmt.Sprintf("%v", v)
							}
						} else if len(instAccounts) > 3 {
							authorityStr = instAccounts[3].PublicKey.String()
						}
						fmt.Printf("    Type: TransferChecked\n")
						fmt.Printf("      Source: %s\n", src)
						fmt.Printf("      Destination: %s\n", dst)
						fmt.Printf("      Amount: %f\n", amount)
						fmt.Printf("      Authority: %s\n", authorityStr)
					}
				case *token.MintToChecked:
					if len(instAccounts) >= 2 && inst.Amount != nil && inst.Decimals != nil {
						mintTo := instAccounts[1].PublicKey
						amount := float64(*inst.Amount) / math.Pow10(int(*inst.Decimals))
						authorityStr := "unknown"
						rv := reflect.ValueOf(inst)
						if rv.Kind() == reflect.Ptr {
							rv = rv.Elem()
						}
						if fv := rv.FieldByName("Authority"); fv.IsValid() && fv.CanInterface() {
							switch v := fv.Interface().(type) {
							case solana.PublicKey:
								authorityStr = v.String()
							case *solana.PublicKey:
								if v != nil {
									authorityStr = v.String()
								}
							case string:
								authorityStr = v
							default:
								authorityStr = fmt.Sprintf("%v", v)
							}
						} else if len(instAccounts) > 2 {
							authorityStr = instAccounts[2].PublicKey.String()
						}
						fmt.Printf("    Type: MintToChecked\n")
						fmt.Printf("      Mint To: %s\n", mintTo)
						fmt.Printf("      Amount: %f\n", amount)
						fmt.Printf("      Authority: %s\n", authorityStr)
					}
				default:
					fmt.Printf("    Type: %T (not fully parsed)\n", inst)
				}
			} else {
				fmt.Printf("    Program not token, skipping detailed decode.\n")
			}
		}
		fmt.Printf("================================================================\n\n")
		return
	}

	// determine if tx is related to target mint
	isRelated := false
	// 1) scan instructions' account keys
	for _, instruction := range tx.Message.Instructions {
		programID := tx.Message.AccountKeys[instruction.ProgramIDIndex]
		for _, accountIndex := range instruction.Accounts {
			accountPubKey := tx.Message.AccountKeys[accountIndex]
			if accountPubKey.Equals(targetMint) {
				isRelated = true
				break
			}
		}
		if isRelated {
			break
		}
		// also consider program id itself (some programs include mint as program?)
		if programID.Equals(targetMint) {
			isRelated = true
			break
		}
	}
	// 2) check token balance changes (pre/post token balances) in meta
	if !isRelated && out.Meta != nil {
		for _, tb := range out.Meta.PreTokenBalances {
			// tb.Mint is a solana.PublicKey — compare as PublicKey
			if tb.Mint.Equals(targetMint) {
				isRelated = true
				break
			}
		}
	}
	if !isRelated && out.Meta != nil {
		for _, tb := range out.Meta.PostTokenBalances {
			if tb.Mint.Equals(targetMint) {
				isRelated = true
				break
			}
		}
	}
	// 3) check inner instructions accounts
	if !isRelated && out.Meta != nil {
		for _, inner := range out.Meta.InnerInstructions {
			for _, innInst := range inner.Instructions {
				for _, ai := range innInst.Accounts {
					if tx.Message.AccountKeys[ai].Equals(targetMint) {
						isRelated = true
						break
					}
				}
				if isRelated {
					break
				}
			}
			if isRelated {
				break
			}
		}
	}
	if !isRelated {
		return
	}

	// Print basic tx info
	fmt.Printf("\n================================================================\n")
	fmt.Printf("✅ Found transaction related to target mint!\n")
	fmt.Printf("  Signature: %s\n", sig)

	// Signatures
	if len(tx.Signatures) > 0 {
		fmt.Printf("  Signatures:\n")
		for i, s := range tx.Signatures {
			fmt.Printf("    [%02d] %s\n", i, s.String())
		}
	}

	// Timestamp and slot
	if out.BlockTime != nil {
		blockTime := time.Unix(int64(*out.BlockTime), 0)
		fmt.Printf("  Timestamp: %s\n", blockTime.Format(time.RFC3339))
	}
	fmt.Printf("  Slot: %d\n", out.Slot)

	// Fee
	feeInSol := float64(out.Meta.Fee) / float64(solana.LAMPORTS_PER_SOL)
	fmt.Printf("  Fee: %.9f SOL\n", feeInSol)

	// Balances
	if out.Meta != nil {
		if len(out.Meta.PreBalances) > 0 {
			fmt.Printf("  PreBalances: [")
			for i, b := range out.Meta.PreBalances {
				if i > 0 {
					fmt.Printf(", ")
				}
				fmt.Printf("%d", b)
			}
			fmt.Printf("]\n")
		}
		if len(out.Meta.PostBalances) > 0 {
			fmt.Printf("  PostBalances: [")
			for i, b := range out.Meta.PostBalances {
				if i > 0 {
					fmt.Printf(", ")
				}
				fmt.Printf("%d", b)
			}
			fmt.Printf("]\n")
		}
	}

	// Also print human-readable token balances if available
	if out.Meta != nil {
		printTokenBalances("PreTokenBalances", out.Meta.PreTokenBalances)
		printTokenBalances("PostTokenBalances", out.Meta.PostTokenBalances)

		// compute & show deltas (human-readable) when decimals are consistent per mint/account
		preMap := buildTokenBalanceMap(out.Meta.PreTokenBalances)
		postMap := buildTokenBalanceMap(out.Meta.PostTokenBalances)
		if len(preMap) > 0 || len(postMap) > 0 {
			fmt.Println("  Token balance changes (accountIndex -> delta raw units):")
			seen := make(map[int]struct{})
			for k := range preMap {
				seen[k] = struct{}{}
			}
			for k := range postMap {
				seen[k] = struct{}{}
			}
			for idx := range seen {
				pre := preMap[idx]
				post := postMap[idx]
				if pre == nil && post == nil {
					continue
				}
				if pre == nil {
					fmt.Printf("    acctIdx=%d delta=+%s\n", idx, post.String())
					continue
				}
				if post == nil {
					fmt.Printf("    acctIdx=%d delta=- %s\n", idx, pre.String())
					continue
				}
				diff := new(big.Int).Sub(post, pre)
				sign := ""
				if diff.Sign() > 0 {
					sign = "+"
				}
				fmt.Printf("    acctIdx=%d delta=%s%s\n", idx, sign, diff.String())
			}
		}
	}

	// Build account metas (correct writable + signer logic)
	header := tx.Message.Header
	accountKeys := tx.Message.AccountKeys
	allMetas := make([]*solana.AccountMeta, len(accountKeys))
	totalAccounts := len(accountKeys)
	for i, key := range accountKeys {
		isSigner := i < int(header.NumRequiredSignatures)
		var isWritable bool
		if isSigner {
			// among signed accounts, the last NumReadonlySignedAccounts are readonly
			writeableSignedCount := int(header.NumRequiredSignatures) - int(header.NumReadonlySignedAccounts)
			isWritable = i < writeableSignedCount
		} else {
			// among unsigned accounts, the last NumReadonlyUnsignedAccounts are readonly
			writeableUnsignedCount := totalAccounts - int(header.NumReadonlyUnsignedAccounts)
			isWritable = i < writeableUnsignedCount
		}
		allMetas[i] = &solana.AccountMeta{
			PublicKey:  key,
			IsSigner:   isSigner,
			IsWritable: isWritable,
		}
	}

	// Print account metas
	fmt.Println("  Accounts:")
	for i, m := range allMetas {
		fmt.Printf("    [%02d] %s signer=%v writable=%v\n", i, m.PublicKey, m.IsSigner, m.IsWritable)
	}

	// Logs
	if out.Meta != nil && len(out.Meta.LogMessages) > 0 {
		fmt.Println("  Log Messages:")
		for _, lm := range out.Meta.LogMessages {
			fmt.Printf("    %s\n", lm)
		}
	}

	// Inner instructions (if present)
	if out.Meta != nil && len(out.Meta.InnerInstructions) > 0 {
		fmt.Println("  Inner Instructions:")
		for _, inner := range out.Meta.InnerInstructions {
			fmt.Printf("    Parent Instruction Index: %d\n", inner.Index)
			for _, innInst := range inner.Instructions {
				// safe program id lookup (uint16 -> int)
				pidIdx := int(innInst.ProgramIDIndex)
				pidStr := fmt.Sprintf("invalid-program-index(%d)", pidIdx)
				if pidIdx >= 0 && pidIdx < len(tx.Message.AccountKeys) {
					pidStr = tx.Message.AccountKeys[pidIdx].String()
				}

				// safely map account indices to strings
				acctStrs := make([]string, len(innInst.Accounts))
				for i, ai := range innInst.Accounts {
					aiIdx := int(ai)
					if aiIdx >= 0 && aiIdx < len(tx.Message.AccountKeys) {
						acctStrs[i] = tx.Message.AccountKeys[aiIdx].String()
					} else {
						acctStrs[i] = fmt.Sprintf("idx=%d(out-of-range)", aiIdx)
					}
				}

				// safe data handling
				dataHex := ""
				if innInst.Data != nil {
					dataHex = hex.EncodeToString(innInst.Data)
				}

				fmt.Printf("      Program: %s Accounts: %v Data(hex): %s\n", pidStr, acctStrs, dataHex)
			}
		}
	}

	fmt.Println("--- Instruction Details ---")
	for idx, instruction := range tx.Message.Instructions {
		progIdx := int(instruction.ProgramIDIndex)
		var programID solana.PublicKey
		if progIdx >= 0 && progIdx < len(tx.Message.AccountKeys) {
			programID = tx.Message.AccountKeys[progIdx]
		} else {
			programID = solana.PublicKey{}
		}
		fmt.Printf("  Instruction #%d (program: %s):\n", idx, programID)

		// print involved accounts for this instruction (guard bounds)
		for j, acctIndex := range instruction.Accounts {
			if int(acctIndex) >= 0 && int(acctIndex) < len(allMetas) {
				am := allMetas[acctIndex]
				fmt.Printf("    acct[%02d] idx=%02d %s signer=%v writable=%v\n", j, acctIndex, am.PublicKey, am.IsSigner, am.IsWritable)
			} else {
				fmt.Printf("    acct[%02d] idx=%02d (out of range)\n", j, acctIndex)
			}
		}

		// raw data hex
		fmt.Printf("    Raw Data (hex): %s\n", hex.EncodeToString(instruction.Data))

		// If token program instruction, attempt decode
		if programID.Equals(solana.TokenProgramID) || programID.Equals(solana.Token2022ProgramID) {
			instAccounts := make([]*solana.AccountMeta, len(instruction.Accounts))
			for k, ai := range instruction.Accounts {
				aiIdx := int(ai)
				if aiIdx >= 0 && aiIdx < len(allMetas) {
					instAccounts[k] = allMetas[aiIdx]
				} else {
					instAccounts[k] = &solana.AccountMeta{PublicKey: solana.PublicKey{}}
				}
			}
			// safe data bytes (instruction.Data is []byte)
			dataBytes := instruction.Data
			if dataBytes == nil {
				dataBytes = []byte{}
			}
			decoded, derr := token.DecodeInstruction(instAccounts, dataBytes)
			if derr != nil {
				fmt.Printf("    token decode error: %v\n", derr)
				continue
			}

			switch inst := decoded.Impl.(type) {
			case *token.TransferChecked:
				if len(instAccounts) >= 3 && inst.Amount != nil && inst.Decimals != nil {
					src := instAccounts[0].PublicKey
					dst := instAccounts[2].PublicKey
					amount := float64(*inst.Amount) / math.Pow10(int(*inst.Decimals))
					// try to obtain authority via reflection; fallback to instAccounts[3] if present
					authorityStr := "unknown"
					rv := reflect.ValueOf(inst)
					if rv.Kind() == reflect.Ptr {
						rv = rv.Elem()
					}
					if fv := rv.FieldByName("Authority"); fv.IsValid() && fv.CanInterface() {
						switch v := fv.Interface().(type) {
						case solana.PublicKey:
							authorityStr = v.String()
						case *solana.PublicKey:
							if v != nil {
								authorityStr = v.String()
							}
						case string:
							authorityStr = v
						default:
							authorityStr = fmt.Sprintf("%v", v)
						}
					} else if len(instAccounts) > 3 {
						authorityStr = instAccounts[3].PublicKey.String()
					}

					fmt.Printf("    Type: TransferChecked\n")
					fmt.Printf("      Source: %s\n", src)
					fmt.Printf("      Destination: %s\n", dst)
					fmt.Printf("      Amount: %f\n", amount)
					fmt.Printf("      Authority: %s\n", authorityStr)
				}
			case *token.MintToChecked:
				if len(instAccounts) >= 2 && inst.Amount != nil && inst.Decimals != nil {
					mintTo := instAccounts[1].PublicKey
					amount := float64(*inst.Amount) / math.Pow10(int(*inst.Decimals))
					// try to obtain authority via reflection; fallback to instAccounts[2] if present
					authorityStr := "unknown"
					rv := reflect.ValueOf(inst)
					if rv.Kind() == reflect.Ptr {
						rv = rv.Elem()
					}
					if fv := rv.FieldByName("Authority"); fv.IsValid() && fv.CanInterface() {
						switch v := fv.Interface().(type) {
						case solana.PublicKey:
							authorityStr = v.String()
						case *solana.PublicKey:
							if v != nil {
								authorityStr = v.String()
							}
						case string:
							authorityStr = v
						default:
							authorityStr = fmt.Sprintf("%v", v)
						}
					} else if len(instAccounts) > 2 {
						authorityStr = instAccounts[2].PublicKey.String()
					}

					fmt.Printf("    Type: MintToChecked\n")
					fmt.Printf("      Mint To: %s\n", mintTo)
					fmt.Printf("      Amount: %f\n", amount)
					fmt.Printf("      Authority: %s\n", authorityStr)
				}
			default:
				// Generic printing for other token instructions
				fmt.Printf("    Type: %T (not fully parsed)\n", inst)
			}
		} else {
			fmt.Printf("    Program not token-2022, skipping detailed decode.\n")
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

// Add helpers for token amount formatting and printing
func formatTokenAmount(amountStr string, decimals int) string {
	i := new(big.Int)
	if _, ok := i.SetString(amountStr, 10); !ok {
		return amountStr
	}
	if decimals <= 0 {
		return i.String()
	}
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)
	intPart := new(big.Int).Div(i, pow)
	frac := new(big.Int).Mod(i, pow)

	// pad fraction with leading zeros to decimals width
	fracStr := frac.String()
	if len(fracStr) < decimals {
		fracStr = strings.Repeat("0", decimals-len(fracStr)) + fracStr
	}
	// trim trailing zeros
	fracStr = strings.TrimRight(fracStr, "0")
	if fracStr == "" {
		return intPart.String()
	}
	return intPart.String() + "." + fracStr
}

func buildTokenBalanceMap(balances []rpc.TokenBalance) map[int]*big.Int {
	m := make(map[int]*big.Int)
	for _, tb := range balances {
		if tb.UiTokenAmount.Amount == "" {
			continue
		}
		v := new(big.Int)
		if _, ok := v.SetString(tb.UiTokenAmount.Amount, 10); ok {
			// AccountIndex is uint16 in rpc.TokenBalance — cast to int for map key
			m[int(tb.AccountIndex)] = v
		}
	}
	return m
}

func printTokenBalances(prefix string, balances []rpc.TokenBalance) {
	if len(balances) == 0 {
		return
	}
	fmt.Printf("  %s:\n", prefix)
	for _, tb := range balances {
		dec := int(tb.UiTokenAmount.Decimals)
		human := formatTokenAmount(tb.UiTokenAmount.Amount, dec)

		// Owner may be *solana.PublicKey (pointer) in rpc.TokenBalance — handle nil safely
		ownerStr := "(none)"
		if tb.Owner != nil {
			ownerStr = tb.Owner.String()
		}

		// tb.Mint may be solana.PublicKey — use String() to print
		fmt.Printf("    acctIdx=%d owner=%s mint=%s amount=%s (raw=%s decimals=%d)\n",
			int(tb.AccountIndex), ownerStr, tb.Mint.String(), human, tb.UiTokenAmount.Amount, dec)
	}
}

# solana-spl-monitor

实时监听 **SPL Token-2022** 的所有交易事件（转账、mint、burn 等）。

## 功能
- WebSocket 订阅指定 Mint
- 解析 `spl-token-2022` 指令
- 实时输出事件 JSON

## 使用方法

```bash
git clone https://github.com/yourusername/solana-spl-monitor.git
cd solana-spl-monitor
go mod tidy

# 修改 config.yaml：
rpc_url: "https://api.mainnet-beta.solana.com"
ws_url: "wss://api.mainnet-beta.solana.com"
mint_address: "YourToken2022MintAddressHere"

# 运行
go run ./cmd/monitor
```

## 示例输出

```
{
  "signature": "5jZ....",
  "slot": 217218855,
  "block_time": "2025-09-01T10:12:43Z",
  "type": "transferChecked",
  "mint": "YourToken2022MintAddressHere",
  "amount": "1000000",
  "decimals": 6,
  "source": "SourceTokenAccount",
  "destination": "DestinationTokenAccount",
  "authority": "OwnerPubKey",
  "is_inner": false
}
```


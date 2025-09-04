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
TARGET_MINT="EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v" go run main.go
```

## 示例输出

详细查看文件 demo.log


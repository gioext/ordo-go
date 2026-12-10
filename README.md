# ordo-go

Go で **AI システム（定義済み計画・固定工程型）** を構築するための、シンプルなオーケストレーション＆Cloudflare AI Gateway コネクタライブラリです。

- モジュール: `github.com/gioext/ordo-go`
- 動作環境: Go `1.27`（`mise.toml` で指定）
- 外部依存: **なし**（Go 標準ライブラリのみ）

## 設計思想と責務境界

進行制御・共通プロンプト規約・外側 JSON 契約・異常分離・共有状態（ログ）をライブラリ側へ隠蔽し、アプリ側は **業務の 5 点（工程の順序・対象・仕事・完了条件・保存方法）** だけを宣言します。

| 責務 | `ordo-go`（ライブラリ側） | アプリ側 |
|---|---|---|
| **進行・並列・ループ** | 上流確定・一方通行の実行（逆流・モグラ叩き禁止）、共有セマフォ（既定 16）、機械検証優先、同一対象の最大 3 試行、Review 異常の独立リトライ、不採用（`decline`）即確定、単一 `Step` の探索補完（最大 2 巡）、最終工程 1 回整形＋1 回機械検証のみ | 工程の順序・対象分解・集約・業務固有の機械検証（`Validate`）と完了条件（`Satisfied`）の宣言のみ |
| **共通プロンプトと入出力契約** | 4 ロール（`worker` / `review` / `coverage` / `finalize`）の共通規約付与、プロンプトキャッシュ向け固定プレフィックス構成、修正時の最小 `correction` 注入（過去履歴遮断）、`Verdict` / `CoverageVerdict` のスキーマ組み立て・厳格検証 | 業務固有の `Goal` / `Instruction` / `Criteria` / ペイロード `OutputSchema` / `TaskPayloadSchema` / 前提 JSON のみ指定 |
| **共有データモデル兼ログ** | 1 実行全体の `RunResult`（`Stages []StageLog` → `Executions []ExecutionLog` の 2 階層）をメモリ上で管理し、`*RunView` / `RunFromContext(ctx)` で各工程へ共有。最後に `wf.Run` の戻り値として返す。**LLM には必要最小限の JSON だけを渡す** | 必要な上流確定結果だけ `*RunView` から取り出す。戻ってきた `RunResult` の保存有無・保存先、および業務データの永続化を担う |
| **異常分離と分母の原則** | 個別対象の異常（タイムアウト・429/5xx・入力起因エラー・応答形式異常）は上限超過で除外スキップして続行。認証・モデル不在・スキーマ違反（401/403/404・設定起因 400）や `ordo.Fatal(err)`・親 `ctx.Err()` は即時停止。成立判定は工程全体の採用総和（分母の原則）で行う | 独自コネクタ等で基盤障害のみ `ordo.Fatal(err)` でラップ。業務的な成立条件を `Satisfied` で定義 |
| **LLM・画像接続** | `ordo.Connector` ベースインターフェース＋組み込み `connector/cloudflare`（`Model` で GPT / Claude / Gemini、`ImageModel` で GPT Images / NanoBanana） | Cloudflare 認証情報・モデル名を指定。独自プロバイダが必要なら `ordo.Connector` を実装。画像生成はアプリ側（`Action` 等）から `ImageModel` を利用 |

## クイックスタート

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector/cloudflare"
)

func main() {
	// 1. Cloudflare AI Gateway クライアントとモデルを作成
	cf, err := cloudflare.New(os.Getenv("CF_ACCOUNT_ID"), os.Getenv("CF_AI_API_TOKEN"))
	if err != nil {
		panic(err)
	}
	workerModel, err := cf.Model("openai/gpt-6-luna")
	if err != nil {
		panic(err)
	}
	reviewModel, err := cf.Model("anthropic/claude-sonnet-5.5")
	if err != nil {
		panic(err)
	}

	// 2. ワークフロー構築
	wf, err := ordo.New(
		ordo.WithParallelism(16),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
		ordo.WithContext(json.RawMessage(`{"theme":"pillows"}`)),
	)
	if err != nil {
		panic(err)
	}

	// 3. 工程を登録（AddAction / AddStep / AddExplore / AddFinalize）
	_ = wf.AddStep(ordo.Step{
		Name:         "extract",
		Goal:         "Extract normalized product attributes",
		Instruction:  "Extract factual price and washability from the product input.",
		OutputSchema: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["price"],"properties":{"price":{"type":"integer"}}}`),
		Review: &ordo.Review{
			Criteria: "Price must be supported by the supplied input without fabrication.",
		},
		Satisfied: ordo.RequireAtLeast(1),
	})

	_ = wf.AddFinalize(ordo.Finalize{
		Name:        "polish",
		Goal:        "Format accepted entries consistently",
		Instruction: "Normalize spacing and labels without altering numbers or facts.",
		Validate: func(_ context.Context, _, out json.RawMessage) (*ordo.Violation, error) {
			if len(out) == 0 {
				return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "output", ImpactOrRequirement: "empty output"}, nil
			}
			return nil, nil
		},
	})

	// 共有 RunView から必要な上流結果を取り出して保存（最終検証を通過した場合のみ実行）
	_ = wf.AddAction("save", func(_ context.Context, run *ordo.RunView) (ordo.ActionResult, error) {
		out, _ := run.StageOutput("polish")
		fmt.Printf("saving run=%s bytes=%d\n", run.RunID(), len(out))
		return ordo.ActionResult{Output: out, Reason: "saved"}, nil
	})

	// 4. 実行（全工程・全実行ログを含む RunResult を返す。保存判断はアプリ側）
	res, err := wf.Run(context.Background(), json.RawMessage(`[{"key":"p1","payload":{"name":"Model A"}}]`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("status=%s degraded=%v stages=%d tokens_in=%d\n", res.Status, res.Degraded, len(res.Stages), res.TotalUsage.InputTokens)
}
```

## 組み込み Cloudflare コネクタ

```go
cf, _ := cloudflare.New(accountID, cfToken)

// テキスト／Vision 構造化 JSON モデル（ordo.Connector 実装）
luna, _   := cf.Model("openai/gpt-6-luna")
sonnet, _ := cf.Model("anthropic/claude-sonnet-5.5")
neon, _   := cf.Model("google/gemini-4-neon")

// 画像生成モデル（独立クライアント・アプリ側の Action 等から利用）
gptImg, _ := cf.ImageModel("openai/gpt-image-2.6-sunburst")
nbImg, _  := cf.ImageModel("google/nano-banana-3")
imgRes, _ := nbImg.Generate(ctx, cloudflare.ImageRequest{
	Prompt:      "Clean minimalist flat illustration of a sailboat on a blue lake.",
	AspectRatio: cloudflare.AspectRatio16x9,
})
```

独自プロバイダを追加したい場合は、`ordo.Connector`（`Call(ctx context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error)`）を実装するだけです。

## デフォルトパラメータ

| パラメータ | デフォルト | 変更手段 |
|---|---|---|
| 並列数上限 | `DefaultParallelism = 16` | `ordo.WithParallelism(n)` |
| 同一対象の最大試行回数 | `DefaultMaxAttempts = 3` | `ordo.WithMaxAttempts(n)` / `Step.MaxAttempts` |
| 探索の総巡数上限（初回含む） | `DefaultExploreMaxRounds = 2` | `Explore.MaxRounds` |
| 1 回のモデル呼び出しタイムアウト | `DefaultCallTimeout = 300s` | `ordo.WithCallTimeout(d)` |
| 思考レベル | `cloudflare.ThinkingHigh` | `cloudflare.WithThinking(...)` |
| 最大出力トークン | `cloudflare.DefaultMaxOutputTokens = 128000` | `cloudflare.WithMaxOutputTokens(n)` |
| Claude プロンプトキャッシュ | `true`（`ephemeral`） | `cloudflare.WithPromptCache(bool)` |
| 画像アスペクト比 / 品質 / 解像度 | `16:9` / `high` / `1K` | `cloudflare.WithAspectRatio` / `WithImageQuality` / `WithImageResolution` |

## ディレクトリ構成

```text
ordo-go/
├── go.mod
├── mise.toml
├── README.md
├── ordo.go              # New / Options / AddAction / AddStep / AddExplore / AddFinalize / Run
├── types.go             # Item / Violation / Verdict / Coverage / Connector / Errors / 関数型
├── run.go               # RunResult / StageLog / ExecutionLog / RunView / RunFromContext
├── runtime.go           # 進行エンジン（Action / Step / Explore / Finalize + 共有セマフォ）
├── prompt.go            # 4 ロール共通規約・固定プレフィックス・Verdict / Coverage スキーマ＆デコーダ
├── e2e_test.go          # 実接続 E2E テスト（//go:build integration）
└── connector/
    └── cloudflare/      # Cloudflare AI Gateway 組み込みコネクタ
        ├── client.go    # Client / Model / HTTP & Fatal 分類
        ├── gpt.go       # OpenAI Responses API 変換
        ├── claude.go    # Anthropic Messages API 変換 + ClaudeWireSchema
        ├── gemini.go    # Google GenerateContent API 変換
        ├── image.go     # ImageModel（GPT Images / NanoBanana）+ PNG 正規化
        └── boundary_test.go # 実接続境界テスト（//go:build integration）
```

## 開発・テスト

```bash
# 静的解析・ビルド確認（オフライン）
go vet -tags=integration ./...
go test -tags=integration -run=^$ ./...

# 実環境への境界テスト・E2E テスト（Cloudflare 認証情報が必要）
CF_ACCOUNT_ID=... CF_AI_API_TOKEN=... go test -tags=integration -race -v ./...
```

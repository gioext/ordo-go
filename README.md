# ordo-go

Go で **AI システム（定義済み計画・固定工程型）** を構築するための、オーケストレーション＆コネクタライブラリです。

- モジュール: `github.com/gioext/ordo-go`
- 動作環境: Go `1.27`（`mise.toml` で指定）
- 外部依存: **なし**（Go 標準ライブラリのみ、公式 LLM SDK 非依存）

## 設計思想と責務境界

AI システムでは、進行制御・共通プロンプト規約・外側 JSON 契約・異常分離・実行ログをライブラリ側へ完全に隠蔽し、アプリ側は **業務の 5 点（工程の順序・対象・仕事・完了条件・保存方法）** だけを宣言します。

| 責務 | `ordo-go`（ライブラリ側） | アプリ側 |
|---|---|---|
| **進行・並列・ループ** | 上流確定・一方通行の実行（逆流・モグラ叩き禁止）、共有セマフォ（既定 16）、機械検証優先、同一対象の最大 3 試行と引き継ぎ、不採用（`decline`）即確定、探索巡数上限（最大 2 巡）、最終工程 1 回整形＋1 回機械検証のみ | 工程の順序・対象分解・集約・業務固有の機械検証（`Validate`）と完了条件（`Satisfied`）の宣言のみ |
| **共通プロンプトと入出力契約** | 4 ロール（`worker` / `review` / `coverage` / `finalize`）の共通規約付与、プロンプトキャッシュ向け固定プレフィックス構成、修正時の最小 `correction` 注入（過去履歴遮断）、`Verdict` / `CoverageVerdict` の出力 JSON Schema・デコード・厳格検証 | 業務固有の `Goal` / `Instruction` / `Criteria` / ペイロード `OutputSchema` / 前提 JSON のみ指定 |
| **管理データモデルとログ** | 1 実行全体の `WorkflowRun`（実行 ID・工程・分散要素・全試行・トークン使用量・除外・結果/エラー）を管理し、`RunFromContext(ctx)` で読み取り専用共有。リアルタイム `EventSink`（`NewJSONLSink`）と完了時 `RunLogSink` を提供。**LLM には `WorkflowRun` 全体を渡さず必要最小限のみ渡す** | 必要な上流確定出力だけ `RunFromContext(ctx)` から取り出す。ログ出力先を注入。**業務データの永続化は完全にアプリ側の責務** |
| **異常分離と分母の原則** | 個別対象の異常（タイムアウト・404・429/5xx・応答形式異常・不正 `Verdict`）は上限超過で除外スキップし工程を続行。`ordo.Fatal(err)`・親 `ctx.Err()`・設定不備のみ即時停止。成立判定は工程全体の採用済み総和（分母の原則）で行う | 独自コネクタ等で基盤障害のみ `ordo.Fatal(err)` でラップ。業務的な成立条件を `Satisfied` で定義 |
| **LLM・画像接続** | `ordo.Connector` ベースインターフェース＋組み込みプロバイダ 4 種（`cloudflare` / `openai` / `anthropic` / `google`）を共通の `Model(name, opts...)` で提供（GPT / Claude / Gemini / GPT Images / NanoBanana3） | 認証情報・モデル名・パラメータを指定。必要なら `ordo.Connector` を実装して独自プラグイン追加 |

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
	// 1. プロバイダクライアント作成（Cloudflare / OpenAI / Anthropic / Google すべて同じ Model(name) API）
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

	// 2. ワークフロー構築（全パラメータにデフォルト値あり、With* で上書き可能）
	wf, err := ordo.New(
		ordo.WithParallelism(16),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
		ordo.WithContext(json.RawMessage(`{"theme":"pillows"}`)),
		ordo.WithEventSink(ordo.NewJSONLSink(os.Stderr)),
	)
	if err != nil {
		panic(err)
	}

	// 3. 工程を登録（AddAction / AddStep / AddExplore / AddFinalize の 4 種のみ）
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
		Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			if len(out) == 0 {
				return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "output", ImpactOrRequirement: "empty output"}, nil
			}
			return nil, nil
		},
	})

	// 最終検証を通過した場合のみ実行される業務データ保存 Action
	_ = wf.AddAction("save", func(ctx context.Context, input json.RawMessage) (ordo.ActionResult, error) {
		view, _ := ordo.RunFromContext(ctx)
		fmt.Printf("saving run=%s\n", view.RunID())
		return ordo.ActionResult{Output: input, Reason: "saved"}, nil
	})

	// 4. 実行（完了・縮退・未達・エラーに関わらず WorkflowRun 管理データモデルを返す）
	run, err := wf.Run(context.Background(), json.RawMessage(`[{"key":"p1","payload":{"name":"Model A"}}]`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("status=%s degraded=%v tokens_in=%d\n", run.Status, run.Degraded, run.TotalUsage.InputTokens)
}
```

## 組み込みコネクタプラグイン（統一 `Provider.Model` API）

すべての接続先が共通の `connector.Provider`（`Model(name string, opts ...connector.ModelOption) (ordo.Connector, error)`）を実装し、モデル名からプロトコル（GPT / Claude / Gemini / GPT Images / NanoBanana3）を自動判別します。

```go
// Cloudflare AI Gateway
cf, _     := cloudflare.New(accountID, cfToken)
luna, _   := cf.Model("openai/gpt-6-luna")
sonnet, _ := cf.Model("anthropic/claude-sonnet-5.5")
neon, _   := cf.Model("google/gemini-4-neon")
img1, _   := cf.Model("openai/gpt-image-2.6-sunburst")
img2, _   := cf.Model("google/nano-banana-3")

// 各社 Direct API（同じモデル表記でそのまま利用可能）
oai, _    := openai.New(openaiKey)
luna, _   := oai.Model("openai/gpt-6-luna")
img1, _   := oai.Model("openai/gpt-image-2.6-sunburst")

anth, _   := anthropic.New(anthropicKey)
sonnet, _ := anth.Model("anthropic/claude-sonnet-5.5")

goog, _   := google.New(geminiKey)
neon, _   := goog.Model("google/gemini-4-neon")
img2, _   := goog.Model("google/nano-banana-3")
```

アプリ側で独自のコネクタを追加する場合は、`ordo.Connector`（`Call(ctx context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error)`）を実装するだけです。

## デフォルトパラメータと変更オプション

| パラメータ | デフォルト | 変更手段 |
|---|---|---|
| 並列数上限 | `DefaultParallelism = 16` | `WithParallelism(n)` |
| 同一対象の最大試行回数 | `DefaultMaxAttempts = 3` | `WithMaxAttempts(n)` / `Step.MaxAttempts` |
| 探索の総巡数上限（初回含む） | `DefaultExploreMaxRounds = 2`（初回 1＋補完 1） | `WithDefaultExploreMaxRounds(n)` / `Explore.MaxRounds` |
| 1 回のモデル呼び出しタイムアウト | `DefaultCallTimeout = 300s` | `WithCallTimeout(d)` / 各工程の `CallTimeout` |
| 既定思考レベル | コネクタ既定 `high`（`ordo` 側は未上書きでコネクタ尊重） | `connector.WithThinking` / `WithDefaultThinking` / 各工程の `Thinking` |
| コネクタ HTTP タイムアウト | `0`（呼び出し元 `ctx` デッドラインに連動） | 各プロバイダの `WithTimeout(d)` |
| コネクタ最大出力トークン | `DefaultMaxOutputTokens = 128000`（GPT / Claude / Gemini 共通） | `connector.WithMaxOutputTokens(n)` |
| Claude プロンプトキャッシュ | `true`（`ephemeral`） | `connector.WithPromptCache(bool)` |
| 画像アスペクト比 / 品質 / 解像度 | `16:9` / `high` / `1K` | `connector.WithAspectRatio` / `WithImageQuality` / `WithImageResolution` |

## ディレクトリ構成

```text
ordo-go/
├── go.mod
├── mise.toml
├── README.md
├── ordo.go              # 公開エントリ（New / Options / AddAction / AddStep / AddExplore / AddFinalize / Run）
├── types.go             # 公開契約型（Item / Violation / Verdict / Coverage / Connector / Errors / 関数型）
├── run.go               # 管理データモデル & 観測性（WorkflowRun / RunView / RunFromContext / EventSink / NewJSONLSink）
├── runtime.go           # 進行エンジン（Action / Step / Explore / Finalize 実行）
├── prompt.go            # 4ロール共通プロンプト規約・キャッシュ用固定プレフィックス・Verdict/Coverageデコーダ
├── e2e_test.go          # 実接続 E2E テスト（//go:build integration）
├── internal/
│   ├── pool/            # 共有セマフォ並列プール
│   ├── budget/          # 対象キー別試行回数予算
│   └── protocol/        # GPT / Claude / Gemini / GPT Images / NanoBanana3 プロトコル変換・HTTP・PNG正規化
└── connector/           # 公開コネクタプラグイン群（統一 Provider.Model API）
    ├── provider.go
    ├── cloudflare/
    │   ├── cloudflare.go
    │   └── boundary_test.go # 実接続境界テスト（//go:build integration）
    ├── openai/
    ├── anthropic/
    └── google/
```

## 開発・テスト

```bash
# 静的解析・ビルド確認（オフライン）
go vet -tags=integration ./...
go test -tags=integration -run=^$ ./...

# 実環境への境界テスト・E2E テスト（Cloudflare 認証情報が必要・推論利用料が発生）
CF_ACCOUNT_ID=... CF_AI_API_TOKEN=... go test -tags=integration -race -v ./...
```

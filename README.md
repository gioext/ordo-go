# ordo-go

Go で **AI システム（定義済み計画・固定工程型）** を構築するための、シンプルなオーケストレーション＆Cloudflare AI Gateway コネクタライブラリです。

- モジュール: `github.com/gioext/ordo-go`
- 動作環境: Go `1.27`（`mise.toml` で指定）
- 外部依存: **なし**（Go 標準ライブラリのみ）

## 設計思想と責務境界

ステージは **`AddModel`（モデル実行工程）** と **`AddFunc`（Go 関数工程）** の 2 種のみです。
進行制御・並列キュー実行・共通プロンプト規約・`OutputSchema` 機械検証・異常分離・共有データモデル兼ログをライブラリ側へ隠蔽し、アプリ側は業務固有の宣言だけに集中します。

| 責務 | `ordo-go`（ライブラリ側） | アプリ側 |
|---|---|---|
| **進行・並列・ループ** | 上流確定・一方通行の実行、単一（`Input`）／並列キュー（`Tasks`）の明示制御（空キュー時は LLM 未呼び出しで通過し終了判定は次工程へ委ねる）、共有セマフォ（既定 16）、`OutputSchema` 必須＆自動機械検証（`Item.OutputSchema` によるタスク別上書き対応）、同一対象の最大 3 試行、Review 異常の独立リトライ、不採用（`decline`）即確定、最終調整は `MaxAttempts: 1`＋`Review: nil` の通常 `ModelStep` で表現 | 工程の順序・タスク投入（`Tasks`）・業務固有の値／引用 URL（`ValidateInput.Citations`）検証（`Validate`）と完了条件（`Satisfied`）・0 件終了判定の宣言のみ |
| **スキーマとプロンプト契約** | `ordo.OutputSchema[T]()`（Go `struct` から strict JSON Schema 自動生成）、`worker` / `review` 共通規約とキャッシュ向け固定プレフィックス、修正時の最小 `correction` 注入（過去履歴遮断）、`OutputSchema` / `Verdict` の自動機械検証 | Go `struct`（`json` / `desc` / `schema` タグ）、`Goal` / `Instruction` / `Criteria` / 値チェック（`Validate`）のみ指定 |
| **共有データモデル兼ログ** | 1 実行全体の `RunResult`（`Stages []StageLog` → `Executions []ExecutionLog` の 2 階層）をメモリ上で管理し、`*RunView` / `RunFromContext(ctx)` で各工程へ共有。最後に `wf.Run` の戻り値として返す。**LLM には必要最小限の JSON だけを渡す** | 必要な上流確定結果だけ `*RunView` から取り出す。戻ってきた `RunResult` の保存有無・保存先、および業務データの永続化を担う |
| **異常分離と分母の原則** | 個別対象の異常（タイムアウト・429/5xx・入力起因エラー・応答形式異常）は上限超過で除外スキップして続行（一時エラー時は直前の修正指示を保持）。認証・モデル不在・スキーマ違反（401/403/404・設定起因 400）・TLS 証明書エラー・工程全体での LLM API 疎通不可・`ordo.Fatal(err)`・親 `ctx.Err()` は実行エラーとして停止。不正な `FuncResult.Status`・不完全な `Violation`・空の `Image.MIMEType/Data` は Fail Fast で拒否。成立判定は工程全体の採用総和（分母の原則）で行う | 独自コネクタ等で基盤障害のみ `ordo.Fatal(err)` でラップ。業務的な成立条件を `Satisfied` で定義 |
| **LLM・画像接続** | `ordo.Connector` ベースインターフェース＋組み込み `connector/cloudflare`（`Model` で GPT / Claude / Gemini、`ImageModel` で GPT Images / NanoBanana） | Cloudflare 認証情報・モデル名を指定。独自プロバイダが必要なら `ordo.Connector` を実装。画像生成はアプリ側（`AddFunc` 等）から `ImageModel` を利用 |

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

type Axis struct {
	Key   string `json:"key" desc:"Unique key" schema:"minLength=1"`
	Topic string `json:"topic" desc:"Comparison axis" schema:"minLength=1"`
}

type AxesPlan struct {
	Axes []Axis `json:"axes" schema:"minItems=2,maxItems=5"`
}

type Finding struct {
	Axis    string `json:"axis" schema:"minLength=1"`
	Summary string `json:"summary" schema:"minLength=1"`
}

type FinalGuide struct {
	Title    string    `json:"title" schema:"minLength=1"`
	Findings []Finding `json:"findings" schema:"minItems=1"`
}

func main() {
	cf, _ := cloudflare.New(os.Getenv("CF_ACCOUNT_ID"), os.Getenv("CF_AI_API_TOKEN"))
	workerModel, _ := cf.Model("openai/gpt-6-luna")
	reviewModel, _ := cf.Model("anthropic/claude-sonnet-5.5")

	wf, _ := ordo.New(
		ordo.WithParallelism(16),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
	)

	// 1. 単一 ModelStep：探索軸を出し切る
	_ = wf.AddModel(ordo.ModelStep{
		Name:         "plan-axes",
		Goal:         "比較に必要な探索軸を出し切る",
		Instruction:  "テーマに対して重複のない比較軸一覧を作成する。",
		OutputSchema: ordo.MustOutputSchema[AxesPlan](),
		Review:       &ordo.Review{Criteria: "必須の比較観点が欠落していないこと。"},
	})

	// 2. 並列 ModelStep：前段の配列を Tasks でキューに積んで並列収集＋個別評価
	_ = wf.AddModel(ordo.ModelStep{
		Name:         "collect",
		Goal:         "担当する比較軸の要点を調査する",
		Instruction:  "割り当てられた軸について簡潔な要点をまとめる。",
		OutputSchema: ordo.MustOutputSchema[Finding](),
		Tasks: func(_ context.Context, run *ordo.RunView) ([]ordo.Item, error) {
			raw, _ := run.StageOutput("plan-axes")
			var plan AxesPlan
			if err := json.Unmarshal(raw, &plan); err != nil {
				return nil, err
			}
			items := make([]ordo.Item, len(plan.Axes))
			for i, ax := range plan.Axes {
				b, _ := json.Marshal(ax)
				items[i] = ordo.Item{Key: ax.Key, Payload: b}
			}
			return items, nil
		},
		Review:    &ordo.Review{Criteria: "根拠のない誇張や誤誘導がないこと。"},
		Satisfied: ordo.RequireAtLeast(1),
	})

	// 3. 単一 ModelStep（最終調整）：前段の採用済み配列を 1 タスクで整形（MaxAttempts: 1、Review なし）
	_ = wf.AddModel(ordo.ModelStep{
		Name:         "polish",
		Goal:         "採用済みの要点を 1 つのガイドへ整形する",
		Connector:    reviewModel,
		Instruction:  "事実や構成を変えず表記と流れだけを整える。",
		OutputSchema: ordo.MustOutputSchema[FinalGuide](),
		MaxAttempts:  1,
	})

	// 4. Func 工程：共有 RunView から結果を取り出して業務データを保存
	_ = wf.AddFunc("save", func(_ context.Context, run *ordo.RunView) (ordo.FuncResult, error) {
		out, _ := run.StageOutput("polish")
		fmt.Printf("saving run=%s bytes=%d\n", run.RunID(), len(out))
		return ordo.FuncResult{Output: out, Reason: "saved"}, nil
	})

	// 実行（工程ログ Stages -> 実行ログ Executions を含む RunResult を返す）
	res, err := wf.Run(context.Background(), json.RawMessage(`{"theme":"おすすめ枕"}`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("status=%s degraded=%v stages=%d tokens_in=%d\n", res.Status, res.Degraded, len(res.Stages), res.TotalUsage.InputTokens)
}
```

## Go struct からのスキーマ生成（`ordo.OutputSchema[T]()`）

- `json:"field_name"`：JSON フィールド名（`json:"-"` は除外、埋め込み struct は展開）
- `desc:"..."`：JSON Schema の `description`（日本語の読点・カンマをそのまま記述可能）
- `schema:"..."`：機械検証制約（`minLength`, `maxLength`, `pattern`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, `minItems`, `maxItems`, `uniqueItems`, `enum=a|b`, `const=...`, `format=...`）
- ポインタ型 `*T` は自動で nullable（`["<T>", "null"]` または `anyOf`）、`struct` は自動で `additionalProperties: false` ＋全フィールド `required`
- `OutputSchema` は全タスクで必須です（通常は `ModelStep.OutputSchema` で指定し、タスクごとにスキーマが異なる動的工程のみ `Item.OutputSchema` で上書きできます）。
- `WebSearch: true` 時の出典 URL 一覧は `ValidateInput.Citations` および `Review` 入力へ自動提供されます。

## 組み込み Cloudflare コネクタ

```go
cf, _ := cloudflare.New(accountID, cfToken)

// テキスト／Vision 構造化 JSON モデル（ordo.Connector 実装）
luna, _   := cf.Model("openai/gpt-6-luna")
sonnet, _ := cf.Model("anthropic/claude-sonnet-5.5")
neon, _   := cf.Model("google/gemini-4-neon")

// 画像生成モデル（独立クライアント・アプリ側の AddFunc 等から利用）
gptImg, _ := cf.ImageModel("openai/gpt-image-2.6-sunburst")
nbImg, _  := cf.ImageModel("google/nano-banana-3")
imgRes, _ := nbImg.Generate(ctx, cloudflare.ImageRequest{
	Prompt:      "Clean minimalist flat illustration of a sailboat on a blue lake.",
	AspectRatio: cloudflare.AspectRatio16x9,
})
```

## デフォルトパラメータ

| パラメータ | デフォルト | 変更手段 |
|---|---|---|
| 並列数上限 | `DefaultParallelism = 16` | `ordo.WithParallelism(n)` |
| 同一対象の最大試行回数 | `DefaultMaxAttempts = 3` | `ordo.WithMaxAttempts(n)` / `ModelStep.MaxAttempts` |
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
├── ordo.go              # New / Options / AddFunc / AddModel / Run
├── types.go             # Item / Violation / Verdict / Connector / Errors / 関数型
├── run.go               # RunResult / StageLog / ExecutionLog / RunView / RunFromContext
├── runtime.go           # 進行エンジン（Func / Model 単一・並列キュー + 共有セマフォ）
├── schema.go            # OutputSchema[T]()（struct -> JSON Schema）+ ゼロ依存機械検証
├── prompt.go            # worker / review 共通規約・固定プレフィックス・Verdict デコーダ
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

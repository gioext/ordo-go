# ordo-go

Go で AI システムを構築するための、Planner-Worker 型オーケストレーションライブラリです。  
利用者が実装するのは **`Worker`** と **`Evaluator`**（およびゴール設定）だけに絞り、並列実行・待ち合わせ・JSON 配列の自動統合・工程内評価ループ・差し戻しといった進行制御をライブラリ内部へ隠蔽します。

- モジュール: `github.com/gioext/ordo-go`
- 動作環境: Go `1.27`（`mise.toml` で指定）
- 外部依存: なし（Go 標準ライブラリのみ、特定 LLM SDK 非依存）

## 基本概念

```mermaid
flowchart TD
    Start["NewOrdo(opts...) / AddStage / Run(ctx, inputJSON)"] --> Dispatch{"入力は JSON 配列?<br/>かつ !WithSingle"}
    Dispatch -->|Yes| Pool["Worker Pool（goroutine並列 / 既定16）"]
    Pool --> Join["JSON 配列へ自動統合"]
    Dispatch -->|No| Single["Worker を 1 回実行<br/>(WithLoopback で nil なら素通し)"]
    Join --> StageKind{"工程の種類"}
    Single --> StageKind
    StageKind -->|AddMechanicalStage| Next["次の工程へ"]
    StageKind -->|AddStage（通常）| StageEval{"工程評価"}
    StageEval -->|未達 & 上限内| Dispatch
    StageEval -->|合格 / ContinueOnExhaustion| Next
    StageEval -->|上限到達 & StopOnExhaustion| Incomplete["Outcome{Completed: false}"]
    StageKind -->|AddStage + WithLoopback（任意）| LoopEval{"全体評価"}
    LoopEval -->|未達 & 上限内| Back["指定工程（既定は先頭工程）へ差し戻し"]
    Back --> Dispatch
    LoopEval -->|合格 / ContinueOnExhaustion| Next
    LoopEval -->|上限到達 & StopOnExhaustion| Incomplete
    Next -->|末尾工程完了| Complete["Outcome{Completed: true}"]
```

### 特徴
- **JSON ベースの抽象入出力**: 工程間のデータ受け渡しはすべて `json.RawMessage` で行い、入出力境界で有効な JSON かを検証します。
- **JSON 配列による自動並列・自動統合**: 工程への入力が JSON 配列 `[a, b, c]` の場合、内部 Planner が各要素に対して `Worker` を goroutine で並列実行（上限は初期化時に指定、デフォルト `16`）し、出力を元の順序で JSON 配列 `[outA, outB, outC]` へ自動統合します。
- **配列をまとめて扱う工程**: 集計や状態保存など、配列を分解せず 1 回で処理したい工程には `WithSingle()` を指定します。
- **3 種類の工程を統一的に組み立て**:
  - **通常工程 (`AddStage`)**: ゴール記述と `Evaluator` が必須。評価未達時は同じ工程を再実行します。
  - **全体評価・差し戻し工程 (`AddStage` + `WithLoopback`)**: 任意で登録可能。評価未達時は過去の工程（既定は先頭工程、`Verdict.NextStage` による動的指定も可）へ差し戻し、合格すれば後続工程（状態保存など）へ進みます。評価前の処理が不要なら `worker` に `nil` を渡せます。
  - **機械的工程 (`AddMechanicalStage`)**: 状態保存や定型変換など、評価が不要な工程。
- **上限到達時の進行ポリシー**: 工程ごとに `WithOnExhaustion(StopOnExhaustion)`（既定）または `WithOnExhaustion(ContinueOnExhaustion)` を指定できます。
- **品質未達とシステムエラーの分離**:
  - 評価不合格や試行上限到達による未達は `Outcome{Completed: false}`（`err == nil`）として返し、すべての不合格理由を `Outcome.Reason` / `Failures` / `History` に構造化して残します。
  - 通信エラー・不正 JSON・評価理由欠落・不正な差し戻し先・`context.Context` キャンセルなどのシステムエラーは再試行せず即座に `error` を返します。
- **状態収束型**: チェックポイントや途中復元機構を持たず、毎回の入力 JSON から目標状態へ収束させます。状態保存はアプリ側の責務として通常工程（`AddMechanicalStage` 等）または `Run` 後の処理で行います。

## インストール

```bash
go get github.com/gioext/ordo-go
```

## クイックスタート

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gioext/ordo-go"
)

func main() {
	type savedResult struct {
		Words  []string `json:"words"`
		Stored bool     `json:"stored"`
	}

	o, err := ordo.NewOrdo(ordo.WithParallelism(16))
	if err != nil {
		panic(err)
	}

	// 工程1: JSON 配列入力が自動で要素ごとに並列実行され、結果が JSON 配列へ統合される
	if err := o.AddStage(
		"uppercase",
		"all words are converted to uppercase",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, fb *ordo.Feedback) (json.RawMessage, error) {
			var word string
			if err := json.Unmarshal(input, &word); err != nil {
				return nil, err
			}
			return json.Marshal(strings.ToUpper(word))
		}),
		ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
			var words []string
			if err := json.Unmarshal(output, &words); err != nil {
				return ordo.Verdict{}, err
			}
			for _, w := range words {
				if w != strings.ToUpper(w) {
					return ordo.Verdict{Pass: false, Reason: "word not uppercased"}, nil
				}
			}
			return ordo.Verdict{Pass: true, Reason: "all words uppercased"}, nil
		}),
	); err != nil {
		panic(err)
	}

	// 工程2（任意）: 全体評価工程。未達なら "uppercase" へ差し戻し、合格なら次の保存工程へ進む
	if err := o.AddStage(
		"workflow-eval",
		"converted words are ready to persist",
		nil, // 評価前の処理が不要な場合は nil で前工程出力をそのまま評価
		ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
			var words []string
			if err := json.Unmarshal(output, &words); err != nil {
				return ordo.Verdict{}, err
			}
			if len(words) == 0 {
				return ordo.Verdict{Pass: false, Reason: "no words to store"}, nil
			}
			return ordo.Verdict{Pass: true, Reason: "ready to persist"}, nil
		}),
		ordo.WithLoopback("uppercase"),
	); err != nil {
		panic(err)
	}

	// 工程3: 機械的な状態保存工程（全体評価を通過したときだけ実行・配列全体を 1 回で受け取る）
	if err := o.AddMechanicalStage(
		"persist",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			var words []string
			if err := json.Unmarshal(input, &words); err != nil {
				return nil, err
			}
			return json.Marshal(savedResult{Words: words, Stored: true})
		}),
		ordo.WithSingle(),
	); err != nil {
		panic(err)
	}

	outcome, err := o.Run(context.Background(), json.RawMessage(`["alpha","beta"]`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("completed=%v output=%s\n", outcome.Completed, outcome.Output)
}
```

## API リファレンス

### 公開インターフェース

```go
// Worker は 1 単位の入力 JSON を処理して出力 JSON を返す。
// 再実行時（工程内リトライまたは差し戻し）は feedback に前回出力と不合格理由が渡される（初回は nil）。
type Worker interface {
	Work(ctx context.Context, input json.RawMessage, feedback *Feedback) (json.RawMessage, error)
}

// Evaluator は設定された goal に対して出力 JSON を評価し、Verdict を返す。
type Evaluator interface {
	Evaluate(ctx context.Context, goal string, output json.RawMessage) (Verdict, error)
}
```

関数で直接実装するためのアダプターとして `WorkerFunc`・`EvaluatorFunc` を提供します。

### 初期化・工程登録・実行

```go
o, err := ordo.NewOrdo(opts...)
err = o.AddStage(name, goal, worker, evaluator, stageOpts...)
err = o.AddMechanicalStage(name, worker, stageOpts...)
outcome, err := o.Run(ctx, inputJSON)
```

### オプションと既定値

| オプション | 対象 | 既定値 | 説明 |
|---|---|---|---|
| `WithParallelism(n)` | `NewOrdo` | `16` (`DefaultParallelism`) | Worker の最大同時 goroutine 数（`0` 指定時は既定値） |
| `WithMaxStageRounds(n)` | `NewOrdo` | `3` (`DefaultMaxStageRounds`) | 通常工程あたりの最大評価ラウンド数（初回＋再実行 2 回） |
| `WithMaxLoopbackRounds(n)` | `NewOrdo` | `3` (`DefaultMaxLoopbackRounds`) | 差し戻し工程（`WithLoopback`）あたりの最大評価ラウンド数（初回＋差し戻し 2 回） |
| `WithLoopback(targetStage)` | `AddStage` | 無効 | 未達時に過去の登録済み工程へ差し戻す（空文字なら先頭工程）。`worker` に `nil` を渡すと前工程出力をそのまま評価 |
| `WithSingle()` | `AddStage` / `AddMechanicalStage` | `false` | JSON 配列入力でも分解せず、そのまま 1 回 `Worker` を実行する |
| `WithOnExhaustion(policy)` | `AddStage` / `AddMechanicalStage` | `StopOnExhaustion` | 評価の上限到達時に停止するか（`StopOnExhaustion`）、未達理由を残して次工程へ進むか（`ContinueOnExhaustion`） |

### 差し戻し先の動的指定 (`Verdict.NextStage`)

`WithLoopback` を付けた工程の `Evaluator` が `Verdict{Pass: false, Reason: "...", NextStage: "refine"}` を返すと、`WithLoopback` の既定ターゲットを上書きして、より手前の登録済み工程 `"refine"` へその工程の入力 JSON と `Feedback{FromLoopback: true, FromStage: ...}` を渡して差し戻します。未登録名の場合は `ErrUnknownStage`、自身以降の工程名の場合は `ErrInvalidConfig` を返します。

### 評価結果と不合格理由の保持

`Verdict.Reason` は合否にかかわらず必須です（空文字の場合は `ErrEmptyReason`）。  
`Run` が返す `Outcome` には以下の情報がすべて JSON シリアライズ可能な形で残ります。

- `Outcome.Completed`: 登録した全工程を完了したか
- `Outcome.Output`: 最終出力 JSON
- `Outcome.Reason`: 最終的な完了理由または打ち切り理由
- `Outcome.History`: 各工程の実行結果（`Evaluated`, `Loopback`, `ParallelItems`, `Rounds`, `Verdict`, `RoundHistory`）
- `Outcome.Failures`: 通常工程・差し戻し工程で発生した全評価不合格の記録

### センチネルエラー

| エラー | 発生条件 |
|---|---|
| `ErrInvalidConfig` | 必須引数欠落、工程名空・重複、工程 0 件での `Run`、先頭工程や機械的工程への `WithLoopback`、自身以降への `Verdict.NextStage`、負の上限値、不正な `ExhaustionPolicy` |
| `ErrInvalidJSON` | `Run` への入力または `Worker` の出力が有効な JSON でない |
| `ErrEmptyReason` | `Evaluator` が空の `Verdict.Reason` を返した |
| `ErrUnknownStage` | `WithLoopback` または `Verdict.NextStage` に未登録の工程名が指定された |

## 開発・テスト

```bash
go vet ./...
go test -race -v ./...
```

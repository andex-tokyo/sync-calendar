# Cloudflare Workers + D1 Google Calendar Sync

2つのGoogleカレンダーを、イベント側にタグや拡張プロパティを保存せず、D1の同期台帳だけで双方向同期するWorkerです。

同期対象カレンダー:

- `tsuchida@andex.tokyo`
- `tsucchy.me@gmail.com`

`primary` は使いません。OAuthしたGoogleアカウントが、両方のカレンダーに読み書き権限を持っている必要があります。

## 実装内容

- A/B 2カレンダーの双方向同期
- 今日（全タイムゾーンをカバーするためUTC前日0時）から `SYNC_DAYS` 日先までを同期ウィンドウとして初回フル同期
- 2回目以降はGoogle Calendar API v3の `syncToken` で増分同期（新規作成は同期ウィンドウ内に制限）。また `FULL_SYNC_INTERVAL_DAYS`（デフォルト7日）ごとに定期フル同期を挟み、時間経過でウィンドウ内に入った既存予定を取りこぼさないように補完
- `410 Gone` 時は `syncToken` を破棄してフル同期に復帰（未変更の既存ペアは片側通知でも 0 サブリクエストでスキップ）
- D1にイベントペア、syncToken、OAuthトークン、ロック、実行履歴を保存（対象イベントIDのみ `DB.batch()` で一括取得、`MAX_DB_QUERIES` で D1 クエリ数も上限制御、`sync_runs` は直近48時間分を自動保持）
- Cronと手動実行が重ならないようD1ロックを使用
- Google APIの `429` / `403 (rateLimitExceeded / userRateLimitExceeded)` / `5xx` をリトライ（`Retry-After` は上限15秒でキャップ、予算残量も考慮）
- `If-Match` (ETag) により更新・削除時の同時編集競合による上書き・誤削除を防止
- サブリクエスト上限 (`MAX_SUBREQUESTS`) に達した場合は安全に途中終了し、次回実行で続きを処理
- 個別イベントの恒久エラー (`400` / 非主催者 `403` 等) のみを隔離して他イベントの同期を継続（カレンダー権限エラー等の広範な `403` は同期失敗として検知）
- 全件完了した場合だけ新しい `syncToken` を保存
- 構造化JSONログを出力（`wrangler.toml` で Workers Observability ログ/トレース有効化）
- `summary` / `description` / `location` / `start` / `end` / `status` を同期（終日⇔時間指定の変更にも対応）
- `attendees` / `reminders` / `conferenceData` / `attachments` は同期対象外
- 特殊イベントタイプ (`birthday`, `workingLocation`, `outOfOffice`, `focusTime` 等) および自身が辞退した招待予定はコピー対象外（承諾後に辞退へ変更された場合も相手側のコピーを削除し、再承諾で復元）
- 繰り返し予定は `singleEvents=true` で展開して扱い、繰り返しマスターのキャンセルも展開済みペアへ伝播
- 削除同期は `ENABLE_DELETE_SYNC=true` で有効。片側削除を相手側にも反映し、ゴミ箱からの復元にも対応します

## ファイル構成

- [src/index.ts](src/index.ts): Worker本体
- [wrangler.toml](wrangler.toml): Worker / Cron / D1設定
- [migrations/0001_initial.sql](migrations/0001_initial.sql): D1 schema
- [.dev.vars.example](.dev.vars.example): ローカル環境変数サンプル
- [tests/sync.test.ts](tests/sync.test.ts): 一貫性検証テスト

## Google Cloud Console 設定

1. Google Cloud Consoleでプロジェクトを作成または選択します。
2. 「APIとサービス」から **Google Calendar API** を有効化します。
3. 「OAuth同意画面」を設定します。
   - User Typeは利用形態に合わせて選択
   - テスト中はOAuthするGoogleアカウントをテストユーザーに追加
4. 「認証情報」から **OAuth クライアント ID** を作成します。
   - アプリケーションの種類: ウェブ アプリケーション
   - 承認済みのリダイレクトURI:
     - ローカル: `http://localhost:8787/oauth/callback`
     - 本番: `https://<your-worker-domain>/oauth/callback`
5. Client ID / Client Secretを控えます。

OAuthスコープは `https://www.googleapis.com/auth/calendar.events` を使います。

## Cloudflare D1 設定

```bash
npm install
npx wrangler d1 create calendar_sync_db
```

作成された `database_id` を [wrangler.toml](wrangler.toml) の `database_id` に設定します。

ローカルDBにmigrationを適用:

```bash
npm run db:migrations:local
```

本番DBにmigrationを適用:

```bash
npm run db:migrations:remote
```

## 環境変数

ローカルでは `.dev.vars.example` を `.dev.vars` にコピーして値を設定します。

```env
ADMIN_TOKEN=replace-with-long-random-token
GOOGLE_CLIENT_ID=replace-with-google-oauth-client-id
GOOGLE_CLIENT_SECRET=replace-with-google-oauth-client-secret
OAUTH_REDIRECT_URI=http://localhost:8787/oauth/callback

CALENDAR_A_ID=tsuchida@andex.tokyo
CALENDAR_B_ID=tsucchy.me@gmail.com
SYNC_DAYS=365
ENABLE_DELETE_SYNC=true
MAX_SUBREQUESTS=40
MAX_DB_QUERIES=40
FULL_SYNC_INTERVAL_DAYS=7
```

本番secret:

```bash
npx wrangler secret put ADMIN_TOKEN
npx wrangler secret put GOOGLE_CLIENT_ID
npx wrangler secret put GOOGLE_CLIENT_SECRET
npx wrangler secret put OAUTH_REDIRECT_URI
```

`CALENDAR_A_ID` / `CALENDAR_B_ID` / `SYNC_DAYS` / `ENABLE_DELETE_SYNC` / `MAX_SUBREQUESTS` / `MAX_DB_QUERIES` / `FULL_SYNC_INTERVAL_DAYS` は [wrangler.toml](wrangler.toml) の `[vars]` に入っています。Cloudflare Workers の Paid プランで1回の処理件数を増やしたい場合は `MAX_SUBREQUESTS`・`MAX_DB_QUERIES` を調整できます（Free プランの上限はそれぞれ 50）。`FULL_SYNC_INTERVAL_DAYS` は `0` にすると定期フル同期を無効化できます。

## ローカル起動・テスト

```bash
npm run build
npm test
npm run dev
```

ヘルスチェック:

```bash
curl http://localhost:8787/health
```

## 初回OAuth

ブラウザで以下を開きます。`/oauth/start` はトークン上書きを防ぐため、管理者トークンが必要です。

```text
http://localhost:8787/oauth/start?admin_token=<ADMIN_TOKEN>
```

両方のカレンダーに読み書きできるGoogleアカウントで認可してください。完了するとD1の `oauth_tokens` にトークンが保存されます。

## 初回同期

```bash
curl -X POST http://localhost:8787/sync \
  -H "Authorization: Bearer <ADMIN_TOKEN>"
```

初回は `timeMin` / `timeMax` 付きのフル同期を行い、全件完了後に各カレンダーの `syncToken` を保存します。件数が `MAX_SUBREQUESTS` を超える場合は `partial: true` で安全に途中終了するため、`partial: false` になるまで再実行（または Cron に任せる）してください。

## 手動同期

```bash
curl -X POST https://<your-worker-domain>/sync \
  -H "Authorization: Bearer <ADMIN_TOKEN>"
```

## Cron同期

[wrangler.toml](wrangler.toml) では5分ごとのCronを設定しています。

```toml
[triggers]
crons = ["*/5 * * * *"]
```

デプロイ:

```bash
npm run deploy
```

Cloudflare WorkersのCron Triggersから定期実行されます。

## ステータス確認

```bash
curl https://<your-worker-domain>/sync/status \
  -H "Authorization: Bearer <ADMIN_TOKEN>"
```

`sync_state`、直近の実行履歴、ロック状態、ペア数、OAuth状態を返します。

## 安全に検証する手順

1. まず検証用カレンダーを2つ作り、`CALENDAR_A_ID` / `CALENDAR_B_ID` を検証用に差し替えます。
2. 安全確認中は `ENABLE_DELETE_SYNC=false` で開始し、問題なければ `true` にします。
3. Aだけに予定を1件作り、手動同期でBにコピーされることを確認します。
4. B側で `summary` / `description` / `location` / 時刻を変更し、手動同期でAに反映されることを確認します。
5. AとBを両方変更してから同期し、`updated` が新しい側の内容が勝つことを確認します。
6. `ENABLE_DELETE_SYNC=false` では片側削除時に相手側が削除されず、`event_pairs.status = delete_recorded` になることを確認します。
7. 問題なければ本番カレンダーIDへ戻し、初回同期前に重要予定のバックアップを取ります。

D1の中身を確認する例:

```bash
npx wrangler d1 execute calendar_sync_db --local --command "SELECT pair_id, calendar_a_event_id, calendar_b_event_id, status FROM event_pairs LIMIT 20"
```

## 注意点

- 既存の同一予定（`summary` / `description` / `location` / `start` / `end` / `status` が一致するもの）が同期ウィンドウ内のA/B両方にある場合は、重複コピーを避けるため自動でペアリングします。
- 繰り返し予定は展開インスタンス単位で扱います。v1では繰り返しルール自体の完全同期は行いません。
- 参加者、通知、会議URL、添付ファイルは意図的に同期しません。
- `ENABLE_DELETE_SYNC=true` では片側削除を相手側にも反映します。重要予定の削除前は意図したカレンダーを操作しているか確認してください。

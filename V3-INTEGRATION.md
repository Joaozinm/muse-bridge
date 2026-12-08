# Integração da v3 no server.py v2 — passo a passo

> Para executar **depois do go-ahead** (ver README-v3.md, "O que falta").
> Este documento descreve as edições; ele não contém trechos do
> `server.py` v2. Os nomes citados (funções, endpoints, arquivos) são
> os nomes públicos da v2, para localizar os pontos de edição.

Pré-requisito: ter em mãos o `server.py` que realmente roda no PC
(o vivo, não a cópia local desatualizada de `~/workspace/muse-bridge/`).
Ver MIGRATION-v3.md, passo 1, para conferir o hash antes de mexer.

## 0. Preparar a pasta no PC

1. No repo `muse-bridge`, criar a branch `muse/ponte-v3` a partir do
   HEAD que está no PC.
2. Copiar para a pasta da ponte, ao lado do `server.py` v2:
   `bridge_v3_sessions.py`, `bridge_v3_pc.py`,
   `bridge_v3_transcript.py` (desta pasta) e a pasta `tests/` da v3.
3. Não apagar nada da v2. O `Install.ps1` não muda nesta etapa
   (só o texto "v2" na mensagem inicial, opcional).

## 1. Imports e estado global

1. No topo do `server.py`, importar os 3 módulos novos.
2. Criar as instâncias globais, logo depois da configuração de
   diretórios: um `SessionManager` (com `default_backend_factory()`),
   um `AuditLog` e um `PcContext` (raízes = pasta do usuário + TEMP
   + repos que forem surgindo; o contexto é remontado a cada pedido
   `/pc/*` para incluir os repos das sessões vivas). O `PcContext`
   lê `BRIDGE_PC_INPUT_ENABLED` com padrão `1` (decisão 4 do João,
   2026-12-08: mouse/teclado ligado por padrão).
3. Manter as constantes da v2 (prazos do vigia, `ELICITATION_POLICY`,
   modelos aceitos) como estão — elas passam a valer **por sessão**.

## 2. Mover o estado global para dentro de Session

Os itens abaixo hoje são globais na v2 e precisam virar estado da
sessão `default` primeiro (para nada mudar no comportamento), e das
demais sessões depois:

- buffer de eventos + `next_seq` + arquivos JSONL
  → `Session.push_event` / `Session.events_since` (já implementados;
  o `Session` grava em `sessions/<nome>/events.jsonl`).
- `pending` + `pending_deadline`
  → `Session.pending` (o `handle_control_request` passa a receber a
  sessão como parâmetro).
- turnos: `cur_turn`, `last_brief`, `last_event_ts`,
  `tools_in_flight`, `bg_tasks`, `cost_base`
  → `Session.open_turn` / `Session.close_turn` / `Session._record_result`.
- `session_id`, `current_model`, `cli_model`, `model_fallback`,
  `model_failures` → atributos da `Session`.
- `login_state` → `Session.login_state` (a checagem de login passa a
  ser por sessão, com o mesmo TTL de 300 s).
- `state.json` → `Session.save_state` / `load_state`, um por sessão,
  em `sessions/<nome>/state.json`. O `state.json` antigo da raiz
  continua valendo para a sessão `default` na primeira migração
  (ler o antigo se o novo não existir).
- `claude_proc`, `claude_lock`, `switch_lock`
  → o processo vive na `Session` (`Session.proc`); o lock de spawn
  vira um lock do `SessionManager` (serializa spawn de qualquer
  sessão) + um lock por sessão.

Regra de ouro: **nenhuma função da v2 continua lendo global de
sessão**. Cada função que hoje usa os globais passa a receber a
`Session` como primeiro parâmetro. As funções puras e testáveis da v2
(`resolve_repo_file`, `classify_login`, `cost_delta`,
`match_elicitation_policy`, `restore_plan`, etc.) não mudam de
assinatura.

## 3. Vigia, elicitation e login por sessão

- O `watchdog_loop` continua com um único thread e um tique por
  segundo, mas o tique itera as sessões do gerenciador e aplica
  `expire_pending`, `watch_turn` e `maybe_respawn` em cada uma.
- O `bridge_alert` de cada sessão vai para o stream **daquela**
  sessão (o `push_event` já é por sessão).
- A política de elicitation (`ELICITATION_POLICY`) continua uma
  tabela única (é decisão do João, não por sessão), mas o prazo
  `ELICIT_WAIT_S` e o cancelamento do turno agem na sessão dona do
  pedido.
- O bloqueio de turno com login expirado (`/send` → 403) passa a
  checar o `login_state` da sessão do pedido.

## 4. Rotas HTTP

No `Handler` (v2), acrescentar antes das rotas legadas:

- `GET /sessions` e `POST /sessions` (criação via
  `SessionManager.create`).
- Rotas `/sessions/{nome}/...` (status, send, events, pending,
  respond, interrupt, restart, switch-repo, turns) delegando para a
  sessão resolvida. O código de cada rota é o mesmo da rota legada
  correspondente, trocando os globais pela sessão.
- `DELETE /sessions/{nome}`.
- Rotas `/pc/*` delegando para `handle_pc_request` com o
  `PcContext` do momento.
- `GET /transcript` passa a usar `render_transcript_html`
  (com a lista de sessões do gerenciador) em vez do HTML fixo da v2.
- `GET /screenshot` (legado) passa a chamar o screenshot do módulo
  `/pc/*` com `monitor=all` e devolver o primeiro PNG, para não
  mudar o comportamento de quem já usa.
- As rotas legadas sem id resolvem a sessão via
  `manager.resolve(None)` (= `default`).

## 5. Partida (`main`)

- O `main` passa a: fazer o bind HTTP primeiro (como na v2),
  restaurar o `state.json` antigo para a sessão `default`
  (repo/modelo/resume), garantir a `default` via
  `manager.ensure_default(repo)`, restaurar as demais sessões do
  `sessions.json` (só as que têm repo válido, com `--resume`),
  e só então subir o `watchdog_loop` e o `serve_forever`.
- O `BRIDGE_DIR` da v3 no PC continua `~/.muse-bridge` (o mesmo da
  v2), para os JSONL e o `state.json` antigos continuarem valendo.
  As sessões novas usam `~/.muse-bridge/sessions/<nome>/`.

## 6. Verificação no PC (depois da integração)

1. `python -m py_compile server.py bridge_v3_*.py` — tem que passar
   sem warnings.
2. Rodar a suíte da v2 (`tests/`: `test_eventlog`, `test_file`,
   `test_model`, `test_policy`, `test_turn`) + a suíte da v3
   (`python -m unittest discover -s tests -t .`) — tudo verde.
3. Subir a ponte com a tarefa parada e o servidor na mão, num
   terminal, e testar (com o Claude Code **desligado** para não
   gastar turno):
   - `GET /health` e `GET /sessions` (só a `default`).
   - `POST /sessions {"name":"mmorpg","repo":"C:\projects\..."}`
     (usar um repo pequeno; o processo `claude` vai subir de verdade).
   - `GET /sessions/mmorpg/status` e `GET /sessions/default/status`
     ao mesmo tempo; `POST /sessions/mmorpg/restart` e confirmar que
     a `default` continua viva.
   - `GET /pc/health`, `GET /pc/files?path=<repo>`,
     `POST /pc/exec {"command":"Get-Date"}`,
     `GET /pc/screenshot?monitor=all`.
   - `GET /transcript` e trocar de sessão no seletor.
4. Só então reinstalar a tarefa com o `Install.ps1` (Stop + Start;
   nunca `Restart-ScheduledTask`) e seguir MIGRATION-v3.md.

## Riscos conhecidos da integração

- **Concorrência:** a v2 usa locks globais; na v3 cada sessão tem o
  seu, mais o lock do gerenciador. O ponto sensível é o `switch_lock`
  (spawn serializado): na v3 ele tem que cobrir o spawn de qualquer
  sessão, senão dois spawns simultâneos correm o risco de embaralhar
  o `state.json`.
- **Custo por turno:** o `total_cost_usd` do CLI é acumulado por
  processo; a base zera a cada spawn (já tratado em
  `Session._record_result`, igual à v2).
- **JSONL antigo:** o `events.jsonl` da raiz continua sendo lido na
  partida só para a sessão `default`; os das outras sessões começam
  vazios. A rotação com `rotation-hold.json` é respeitada por sessão.
- **Login:** `claude auth status` é global da conta, não por sessão;
  o cache por sessão pode divergir por até 300 s. Aceitável (é o
  mesmo TTL da v2).

# Servidor Muse Racing — corrida rápida multiplayer

Servidor online do modo **Corrida Rápida** do Muse Racing. Ele junta de **2 a 6 jogadores**, escolhe uma pista de 1 a 30, faz a contagem de 5 segundos e repassa a posição/velocidade dos carros em tempo real por WebSocket.

Arquivos deste repositório:

- `server.js` — o servidor (HTTP + WebSocket, sem banco de dados)
- `package.json` — dependência `ws` e comando de início
- `README.md` — este passo a passo

> Não coloque senha, token ou chave secreta neste repositório. Este servidor não precisa de nenhuma senha nem variável de ambiente: o Render informa a porta automaticamente.

---

## Parte 1 — Criar o repositório no GitHub

Você já conectou o GitHub no Render, mas ainda não existe nenhum repositório — por isso apareceu **“No repositories found”**. Primeiro crie o repositório:

1. Abra **github.com** no navegador do celular e entre na sua conta.
2. Toque no **+** (canto superior) e depois em **New repository**.
3. Em **Repository name**, escreva: `muse-racing-servidor`
4. Deixe **Public** ou escolha **Private** — os dois funcionam, porque você autorizou o Render em “All repositories”.
5. **Não** marque “Add a README file” (o README já vai junto no envio).
6. Toque em **Create repository**.
7. Na página do repositório novo, toque em **uploading an existing file** (ou **Add file → Upload files**).
8. Selecione os três arquivos: `server.js`, `package.json` e `README.md`.
9. Toque em **Commit changes** para enviar.

Confira se os três arquivos aparecem na página do repositório, na raiz (sem pasta por cima deles).

## Parte 2 — Criar o serviço no Render

1. Volte para **dashboard.render.com** (a tela “new Web Service” onde você parou).
2. Se o repositório não aparecer de imediato, atualize a página. Agora `muse-racing-servidor` deve estar na lista.
3. Toque no repositório `muse-racing-servidor` para selecioná-lo.
4. Preencha assim:
   - **Name:** `muse-racing-servidor`
   - **Region:** qualquer uma (a mais perto, se houver opção)
   - **Branch:** `main`
   - **Runtime / Language:** `Node`
   - **Build Command:** `npm install`
   - **Start Command:** `npm start`
   - **Instance Type:** `Free`
5. Toque em **Create Web Service** (ou **Deploy**).
6. Aguarde alguns minutos. Quando aparecer **Live** (verde), o servidor está no ar.

## Parte 3 — Pegar o endereço do servidor

No topo da página do serviço, o Render mostra um endereço parecido com:

```text
https://muse-racing-servidor.onrender.com
```

- Para testar no navegador, abra esse endereço (ou acrescente `/health`). Deve aparecer algo como `{"ok":true,"service":"muse-racing-servidor",...}`.
- O endereço que o **jogo** usa é o mesmo, trocando `https://` por `wss://`:

```text
wss://muse-racing-servidor.onrender.com
```

Envie esse endereço `wss://...` para ligar o modo online no jogo. **Não envie sua senha do GitHub nem do Render** — só o endereço público do serviço.

### Observação sobre o plano gratuito

No plano Free, o Render “dorme” o servidor depois de um tempo sem uso. A primeira conexão pode demorar cerca de 1 minuto para acordar; depois disso funciona normal. Se o jogo crescer e isso atrapalhar, dá para trocar para um plano pago depois, sem mudar o código.

## Como atualizar o servidor depois

1. No GitHub, abra o repositório `muse-racing-servidor`.
2. Envie a nova versão do arquivo alterado (**Add file → Upload files** ou edite pelo lápis) e confirme com **Commit changes**.
3. O Render percebe a mudança e faz o deploy novo sozinho.

---

## Protocolo (para ligar no jogo)

Conexão: WebSocket em `wss://SEU-SERVICO.onrender.com`. Todas as mensagens são JSON.

### O jogo envia

Entrar na corrida rápida:

```json
{ "type": "join", "name": "Jota Games", "carId": "uno", "carName": "Fia Unno", "color": "#ff0000" }
```

Estado do carro durante a corrida (enviar umas 10–20 vezes por segundo):

```json
{ "type": "state", "x": 0, "y": 0, "z": 120.5, "heading": 0.1, "speed": 180, "progress": 0.35, "lap": 2, "position": 3, "clientTime": 123456 }
```

- `progress`: avanço na pista de 0 a 1 (o jogo pode usar o campo que fizer sentido e ignorar os outros; todos são opcionais e numéricos).

Ao terminar:

```json
{ "type": "finish", "timeMs": 123456 }
```

Sair da fila/corrida: `{ "type": "leave" }` · Medir ping: `{ "type": "ping", "clientTime": 123456 }`

### O servidor envia

| Tipo | Quando |
| --- | --- |
| `welcome` | Ao conectar. Traz `playerId`, `minPlayers` (2) e `maxPlayers` (6). |
| `queued` / `queue` | Aguardando jogadores; traz quantos estão esperando. |
| `joined_room` | Entrou numa sala; traz `roomId`, `trackId` (1–30), `seed` e a lista `players`. |
| `player_joined` / `player_left` | Outro jogador entrou ou saiu. |
| `countdown` | A corrida vai começar; traz `startsAt` (horário do servidor), `countdownMs` (5000), `trackId` e `players`. |
| `countdown_cancelled` | Alguém saiu e sobrou menos de 2 jogadores. |
| `race_start` | Largada! |
| `player_state` | Estado do carro de outro jogador (mesmos campos do `state`, com `playerId`). |
| `player_finished` | Um jogador terminou; traz `result` e `results` até o momento. |
| `race_finished` | Todos terminaram; traz `results` finais em ordem de chegada. |
| `pong` | Resposta ao `ping`, com `serverTime`. |
| `error` | Algo deu errado; traz `code` e `message`. |

Cada jogador na lista `players` tem: `id`, `name`, `carId`, `carName` e `color`.

## Testar localmente (opcional, em um computador)

```bash
npm install
npm start
```

Depois abra `http://localhost:10000/health` no navegador. Deve responder `{"ok":true,...}`.

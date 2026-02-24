# RTDS Mktdata (Polymarket)

Projeto em Python para baixar dados RTDS em tempo real da Polymarket via
WebSocket, gravando CSV diario por ativo e fonte.

## Como rodar

1) Crie um ambiente e instale dependencias:

```bash
python -m venv .venv
. .venv/Scripts/activate
pip install -r requirements.txt
```

2) Ajuste o arquivo `config.json` com endereco, pasta e paths do payload.
   Se quiser usar outro arquivo, defina `RTDS_CONFIG_PATH`.

3) Execute:

```bash
python rtds.py
```

Os arquivos sao salvos em `data/<asset>/<source>/YYYY-MM-DD.csv`.

## Observacoes

- O endpoint e o schema variam por provedor. Ajuste os paths no JSONC para
  apontar para os campos corretos da resposta.
- Em Windows, nomes com barra (ex.: btc/usd) sao normalizados para `btc_usd`.

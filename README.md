# Clima ETL

Pipeline em Python que consolida dados climáticos de São Paulo e Curitiba em um banco relacional. O relatório compara a chuva acumulada e a média das temperaturas máximas no período carregado, por cidade e mês.

```text
Open-Meteo REST → validação em Python → SQLite → relatório SQL
```

## Execute em dois minutos

Você precisa de Python 3.11 ou superior. Rode os comandos na raiz do repositório.

```bash
python pipeline.py --start 2025-01-01 --end 2025-01-07
python pipeline.py --report
python -m unittest discover -s tests -v
```

O banco é criado em `data/weather.db`. Use `--db caminho.db` em ambos os comandos para escolher outro local. O relatório exibe cidade, mês, dias carregados, média das máximas em °C e chuva acumulada em mm. Um mês pode estar parcialmente carregado. A coluna de dias mostra a cobertura.

## Como o pipeline funciona

- **Extração.** Consulta a [API histórica do Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api) com o modelo ERA5. Limita cada requisição a 20 segundos e tenta novamente em falhas de conexão, respostas 429 e erros 5xx.
- **Transformação.** Converte as séries em linhas por cidade e data. Valida unidades, cobertura do período, alinhamento das séries e valores numéricos.
- **Carga.** Faz o upsert em lote pela chave composta `(city, day)`, que também indexa as consultas por cidade e data. As medições e o registro da execução são gravados na mesma transação. Reprocessar o período atualiza os dados sem duplicar medições.
- **Consumo.** A view `weather_monthly` centraliza os agregados usados no relatório. A tabela `etl_runs` registra as cargas bem-sucedidas. Falhas saem com código 1 e aparecem nos logs.

## Automação

O GitHub Actions roda os testes em pushes e pull requests. A coleta pode ser disparada manualmente na aba **Actions** e está configurada para rodar diariamente às 10h23 UTC. A execução padrão coleta uma janela de sete dias que termina sete dias antes da data UTC para acomodar o atraso da fonte. Cada execução na nuvem gera um banco e um relatório próprios, disponíveis como artefato por 14 dias. As execuções locais acumulam o histórico enquanto usam o mesmo arquivo de banco.

SQLite reduz a configuração para quem quer avaliar o projeto. Em produção, um banco gerenciado permitiria manter o histórico entre execuções na nuvem. Por exemplo, uma migração para Oracle usaria `MERGE` na carga e poderia encapsular a publicação de agregados em PL/SQL.

Dados históricos de [Open-Meteo](https://open-meteo.com/), modelo ERA5.

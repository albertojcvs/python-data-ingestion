# Bronze/Prata/Ouro — Ingestão de Dados IBGE/SIDRA/Arboviroses

Pipeline de ingestão seguindo a arquitetura Medallion, consumindo APIs públicas do IBGE, SIDRA (incluindo o Censo Demográfico 2022) e os ZIPs de arboviroses (SINAN) do Ministério da Saúde, com persistência no PostgreSQL em três schemas:

- **`bronze`** — dados exatamente como baixados da fonte (nomes de coluna originais da API), sem qualquer transformação.
- **`prata`** — dados normalizados (snake_case) e com metadados de auditoria. Para a maioria das tabelas, 1:1 com o bronze; para as 28 tabelas do Censo 2022 (ver [Mapeamento_Variaveis_Dados_Agregados.md](Mapeamento_Variaveis_Dados_Agregados.md)), consolidadas em 3 tabelas por bloco temático (`censo_socioeconomico`, `censo_demografico_urbano`, `censo_infra_saneamento`); para arboviroses, uma tabela por doença com granularidade de caso, mas reduzida a ~15 colunas relevantes e com os desfechos decodificados (nunca 1:1 com o bronze completo — um único ano de dengue já passa de 1 milhão de linhas).
- **`ouro`** — `perfil_socioeconomico_municipal`, uma tabela única com uma linha por município, juntando os 3 blocos do Censo 2022 com a tabela prata legada (PIB); `indicadores_arboviroses_municipio`, uma linha por (município, ano) com indicadores agregados (confirmação, letalidade, hospitalização, incidência) por doença.

---

## Arquitetura

```
bronze_zone/
├── config/
│   ├── config.py          # Configurações globais (lidas de .env)
│   └── database.py        # Engine SQLAlchemy (Singleton) + helpers de DB
├── connectors/
│   └── api_client.py      # Clientes HTTP IBGE e SIDRA (requests + retries)
├── pipeline/
│   ├── etl.py             # BaseIngestor (contrato ABC) + Orchestrator
│   └── transform.py       # Consolidação bronze → prata (blocos) → ouro (Censo 2022)
├── sql/                   # DDL das tabelas bronze (create_bronze_tables.sql)
├── logs/                  # Logs gerados em runtime
├── logger.py              # Configuração centralizada de logging
├── main.py                # Ponto de entrada do pipeline
├── .env                   # Variáveis de ambiente (não versionado)
└── requirements.txt
```

---

## Pré-requisitos

| Requisito | Versão mínima |
|---|---|
| Python | 3.11 |
| psycopg2-binary | 2.9+ |
| PostgreSQL | 14+ |

---

## Instalação

```bash
# 1. Criar e ativar ambiente virtual
python -m venv .venv
.venv\Scripts\activate        # Windows
source .venv/bin/activate     # Linux/macOS

# 2. Instalar dependências
pip install -r requirements.txt
```

---

## Configuração

Crie um arquivo `.env` na raiz do projeto `bronze_zone/`:

```env
# API
IBGE_BASE_URL=https://servicodados.ibge.gov.br/api/v1
SIDRA_BASE_URL=https://apisidra.ibge.gov.br
ARBOVIROSES_S3_BASE_URL=https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br
REQUEST_TIMEOUT=30
REQUEST_MAX_RETRIES=3

# PostgreSQL
DB_SERVER=localhost
DB_PORT=5432
DB_NAME=faculdade_db
DB_SCHEMA=bronze
DB_USER=postgres
DB_PASSWORD=postgres
DB_ADMIN_DATABASE=postgres

# Logging
LOG_LEVEL=INFO
```

### PostgreSQL em Docker

Este repositório inclui um container local de PostgreSQL via [docker-compose.yml](docker-compose.yml):

```bash
docker compose up -d
```

O banco `faculdade_db` e os schemas `bronze`/`prata`/`ouro` continuam sendo criados
automaticamente pelo pipeline (`ensure_database()`/`ensure_schema()`) na primeira
execução.

---

## Execução

```bash
cd bronze_zone
python main.py
```

O pipeline cria o banco `faculdade_db` e os schemas `bronze`/`prata`/`ouro` automaticamente se não existirem.

---

## Fluxo do Pipeline

```
main.py
  └── ensure_database()       # Cria banco faculdade_db se não existir
  └── test_connection()       # Valida conexão PostgreSQL
  └── ensure_schema() x3      # Cria schemas bronze, prata e ouro se não existirem
  └── Orchestrator.run_all()
        └── [Para cada ingestor]
              ├── extract()               # Consulta API → DataFrame bruto
              ├── _load_raw()              # (dual_layer) DataFrame bruto → bronze.<tabela>
              ├── normalize_columns()      # snake_case
              ├── _add_audit_columns()     # dt_ingestao, origem_api, status_carga
              └── _load()                  # DataFrame normalizado → prata.<tabela>
                                            # (dual_layer) ou bronze.<tabela> (senão)
                                            # bronze/prata não exportam CSV
  └── _run_consolidation()    # Após todos os ingestores (Censo 2022):
        ├── build_prata_block() x3   # bronze.censo_* → prata.censo_socioeconomico/
        │                            # censo_demografico_urbano/censo_infra_saneamento
        └── build_gold_perfil_municipal()  # 3 blocos + 1 tabela prata legada
                                            # → ouro.perfil_socioeconomico_municipal
  └── _run_consolidation_arboviroses()  # Depois do Censo (usa a população do Censo):
        ├── build_prata_arboviroses() x3   # bronze.arboviroses_{doenca} → prata.arboviroses_{doenca}
        │                                  # (SELECT reduzido + decodificação, não a tabela inteira)
        └── build_gold_indicadores_arboviroses()  # 3 doenças + população do Censo
                                                    # → ouro.indicadores_arboviroses_municipio
```

---

## Tabelas Ingeridas

### Bronze + prata 1:1 (`dual_layer=True`)

IBGE e a tabela SIDRA legada (sem equivalente no Censo 2022) são gravados em
**dois schemas** por tabela: `bronze.<tabela>` (colunas exatamente como a API retorna)
e `prata.<tabela>` (colunas normalizadas em snake_case + auditoria).

| Tabela | Fonte | Registros | Descrição |
|---|---|---|---|
| `estados` | IBGE REST | 27 | UFs com sigla, nome e região |
| `municipios` | IBGE REST | 5.571 | Municípios do Brasil |
| `bronze_pib` | SIDRA 5938 (n6) | ~5.570 | PIB a preços correntes por município |

> **Removidas:** `saude_mortalidade_infantil` (SIDRA 2612) e `saude_esperanca_vida` (SIDRA 3175)
> foram tiradas do pipeline — os códigos SIDRA não correspondiam ao indicador do nome da coluna
> (2612 é "Nascidos vivos ocorridos no ano", 3175 é "População residente" do Censo 2010; nenhuma
> das duas é uma taxa de mortalidade infantil ou esperança de vida). Não foi encontrado um
> código SIDRA válido para nenhum dos dois indicadores no recorte de município — ver
> [Mapeamento_Ouro_Fontes_IBGE_SIDRA.md](Mapeamento_Ouro_Fontes_IBGE_SIDRA.md).

### Censo Demográfico 2022 (`dual_layer=False` — bronze por tabela, prata consolidada por bloco)

28 tabelas SIDRA (Censo 2022), cada uma gravada como uma tabela `bronze.<tabela>` própria
(dado completo, todas as variáveis e a quebra de classificação relevante). A camada prata
**não** é 1:1 — as tabelas de cada bloco são consolidadas em uma única tabela prata, uma
linha por município (ver [Mapeamento_Variaveis_Dados_Agregados.md](Mapeamento_Variaveis_Dados_Agregados.md)
para a análise completa por variável, incluindo por que os códigos SIDRA usados às vezes
diferem dos citados no documento original — alguns eram números de linha do catálogo
[dado_agregados.txt](dado_agregados.txt), não códigos de tabela).

Substituíram as gerações 2010/PNAD anteriores: `populacao_por_municipio` (1612) →
`censo_populacao_residente`; `bronze_analfabetismo` (1378) → `censo_taxa_analfabetismo`;
`bronze_densidade` (1301) → `censo_densidade_populacional`; `bronze_saneamento` (1393) →
`censo_esgotamento_domicilios`.

| Bloco (→ `prata.<bloco>`) | Tabelas bronze | Observação |
|---|---|---|
| `censo_socioeconomico` | 8 tabelas SIDRA (analfabetismo, renda, força de trabalho, ocupação) | Taxa de desemprego é um proxy — SIDRA não publica uma taxa pronta |
| `censo_demografico_urbano` | 11 tabelas SIDRA (densidade, urbanização, migração, deslocamento) | `censo_densidade_populacional` e `censo_populacao_residente` vêm da mesma tabela SIDRA (4714), filtradas por variável diferente |
| `censo_infra_saneamento` | 9 tabelas SIDRA (esgotamento, lixo, água, estabelecimentos de saúde) | Tabelas de água com classificação dupla (ex: forma de abastecimento × canalização) paginam por UF — ver nota técnica abaixo |

### Arboviroses (bronze bruto por doença; prata/ouro consolidados por leitura, não `dual_layer`)

| Tabela | Fonte | Registros (2020, referência) | Descrição |
|---|---|---|---|
| `bronze.arboviroses_dengue` | S3 SINAN (2016-2026) | ~1,5 milhão/ano | Casos notificados de dengue, um ZIP por ano, todas as colunas originais |
| `bronze.arboviroses_chikungunya` | S3 SINAN (2016-2026) | ~100 mil/ano | Casos notificados de chikungunya, um ZIP por ano |
| `bronze.arboviroses_zika` | S3 SINAN (2016-2026) | ~20 mil/ano | Casos notificados de zika, um ZIP por ano — ficha mais enxuta, sem sintomas/sorologia/gravidade |
| `prata.arboviroses_dengue` / `_chikungunya` / `_zika` | bronze da própria doença | mesma contagem do bronze | 1 linha por caso, reduzida a ~15 colunas (identificação, local de residência, demografia, desfecho) e com os desfechos decodificados (`caso_confirmado`, `obito`, `hospitalizado`, `autoctone`, `caso_grave`) |

> **Nota — campos excluídos:** `IN_VINCULA`, `CS_SUSPEIT`, `CS_FLXRET`, `FLXRECEBI`,
> `TPUNINOT`, `DT_NASC` — campos de controle interno/fluxo do SINAN sem relevância para
> arboviroses (vinculação a hanseníase/tuberculose, suspeita de sarampo/rubéola/meningite/AIDS,
> etc.) — são removidos de `ArbovirosesIngestor._EXCLUDED_COLUMNS` quando presentes (nem toda
> doença/ano/lote os tem), antes de qualquer persistência. É a única exceção à regra de que o
> bronze mantém os dados exatamente como baixados.
>
> **Nota — carga em lotes (dengue 2016/2019/2024):** esses anos chegam a milhões de casos —
> um `DataFrame` único com o ano inteiro já foi medido em ~6-7GB de RSS para 2020 (menor que os
> três acima). Por isso `ArbovirosesIngestor` processa em lotes de `batch_size` registros (padrão
> 50.000): `ArbovirosesClient.iter_casos()` faz streaming do JSON via `ijson` em vez de carregar
> o array inteiro, e cada lote é gravado com `DatabaseManager.copy_dataframe()` (COPY do
> Postgres, bem mais rápido que o INSERT em lote padrão) antes do próximo ser lido — o pico de
> memória fica limitado a um lote, não ao ano inteiro.

### Ouro

| Tabela | Fonte | Descrição |
|---|---|---|
| `ouro.perfil_socioeconomico_municipal` | 3 blocos censo 2022 + 1 tabela prata legada (PIB) | Uma linha por município; tabelas com quebra de categoria (esgotamento, água, etc.) viram uma coluna por categoria (pivot) |
| `ouro.indicadores_arboviroses_municipio` | 3 tabelas prata de arboviroses + população de `perfil_socioeconomico_municipal` | Uma linha por (município, ano); indicadores prefixados por doença (`dengue_taxa_confirmacao`, `dengue_taxa_letalidade`, `dengue_incidencia_por_100k`, etc.) — incidência usa a população do Censo 2022 como denominador fixo para todos os anos (2016-2026), já que não há estimativa populacional anual disponível |

### Nota técnica: limites do SIDRA e do PostgreSQL

Duas restrições reais foram descobertas construindo as 28 tabelas do Censo 2022 — ambas
já tratadas no código, documentadas aqui para quem for adicionar novas tabelas:

- **SIDRA limita qualquer requisição a 50.000 valores retornados.** Tabelas com muitas
  categorias de classificação, consultadas para todos os ~5.570 municípios de uma vez,
  ultrapassam esse limite (ex: água com classificação dupla = 36 categorias × 5.570 =
  200.520). `SIDRAClient.get_tabela()` detecta esse erro específico (não qualquer 400) e
  refaz a consulta paginando por UF automaticamente — mais lento (27 requisições em vez
  de 1), mas transparente para quem chama.
- **PostgreSQL trunca identificadores de coluna em 63 bytes.** Colunas pivotadas
  combinam o nome da tabela de origem com o nome da categoria e facilmente ultrapassam
  esse limite — duas categorias diferentes podem truncar para o mesmo nome e colidir
  silenciosamente. `pipeline/transform.py`'s `_safe_column_name()` trunca e adiciona um
  sufixo hash (calculado sobre o nome completo, não truncado) para garantir unicidade.
- **Os códigos de classificação do SINAN (`CLASSI_FIN`) são compartilhados entre dengue
  e chikungunya, mas com significados diferentes por doença** — `5`=Descartado e
  `8`=Inconclusivo valem para as duas, mas `10`/`11`/`12` só fazem sentido para dengue
  (Dengue / c/ sinais de alarme / grave) e `13` só para chikungunya. Assumir "o mesmo
  código de confirmação vale pras duas doenças" é um erro fácil de cometer (aconteceu
  numa primeira versão deste código) — confirmado contra o Dicionário de Dados oficial
  do SINAN e a distribuição real dos códigos antes de fechar `_CLASSI_FIN_CONFIRMADO`
  em `pipeline/transform.py`.
- **`COPY` do PostgreSQL exige que as colunas do DataFrame batam exatamente com a tabela**
  (diferente de `to_sql`, que tolera uma lista menor). Como lotes diferentes de um mesmo
  ano de arbovirose podem trazer campos opcionais distintos (ex: um campo de fluxo ausente
  em parte dos registros), `DatabaseManager.copy_dataframe()` roda `ALTER TABLE ADD COLUMN`
  para qualquer coluna nova antes de cada `COPY`, em vez de assumir um schema fixo definido
  pelo primeiro lote.

---

## Adicionando um Novo Ingestor

Basta adicionar uma entrada em `main.py` → `build_ingestors()`. Não é necessário criar arquivos extras.

**Para uma tabela do SIDRA independente** (bronze + prata 1:1):
```python
# Em main.py, dentro de build_ingestors():
SIDRAIngestor(
    table="nome_da_tabela",
    tabela="CODIGO_SIDRA",  # código numérico da tabela
    nivel="n3",             # n1=Brasil, n2=Região, n3=Estado, n6=Município
)
```

**Para uma tabela do Censo 2022** (bronze próprio, prata consolidada por bloco):
```python
# Em main.py, adicione um _CensoTable a CENSO_SOCIOECONOMICO, CENSO_DEMOGRAFICO_URBANO
# ou CENSO_INFRA_SANEAMENTO — a mesma entrada gera o ingestor bronze e alimenta
# build_prata_block(). Confira /agregados/{tabela}/metadados antes de definir
# variavel/classificacao (ver "Nota técnica" acima e o Mapeamento_Variaveis_Dados_Agregados.md).
_CensoTable(
    "censo_nome_da_tabela", "CODIGO_SIDRA",
    "Rótulo legível -> nome da coluna prata",
    classificacao="c{id}/all",                 # se a tabela tiver categorias a preservar
    classificacao_cols=("dimensao_normalizada",),  # nome da coluna após normalize_columns()
    prata_variavel_codigo="ID_DA_VARIAVEL",    # se a tabela tiver mais de uma variável
)
```

**Para um endpoint REST do IBGE:**
```python
IBGEIngestor(
    table="nome_da_tabela",
    fetch_fn=lambda c: c.get_estados(),  # método do IBGEClient
    source_url="https://url-para-auditoria",
)
```

**Para uma doença de arbovirose (SINAN/S3):**
```python
ArbovirosesIngestor(doenca="dengue", ano=2020)  # uma instância por (doença, ano)
```
Doenças suportadas: ver `ArbovirosesClient.SINAN_DISEASES` em [connectors/api_client.py](connectors/api_client.py).

Para descobrir códigos SIDRA: https://sidra.ibge.gov.br

---

## Padrão de Colunas

Toda tabela alimentada por um `BaseIngestor` (`bronze` e `prata` 1:1, e as 28 tabelas
bronze do Censo 2022) inclui as mesmas três colunas de auditoria:

| Coluna | Tipo | Descrição |
|---|---|---|
| `dt_ingestao` | TIMESTAMP | Timestamp UTC da carga |
| `origem_api` | TEXT | URL consultada |
| `status_carga` | TEXT | `SUCESSO` / `ERRO` |

As tabelas prata consolidadas (`censo_*`, `arboviroses_*`) e as tabelas ouro são
derivadas — não têm essas colunas de auditoria, pois são recalculadas a cada execução a
partir das tabelas bronze já auditadas (`replace_dataframe`, não `insert_dataframe`).

A diferença entre as camadas está nas colunas de dados: em `bronze` elas mantêm o nome
exato retornado pela API (ex: `"Unidade da Federação"`, `regiao.id`); em `prata` elas
passam por `normalize_columns()` (snake_case, sem acentos — ex: `unidade_da_federacao`,
`regiao_id`).

---

## Tecnologias

- **Python 3.11+**
- **requests** — cliente HTTP com retry automático
- **pandas** — manipulação de DataFrames
- **SQLAlchemy 2.x** — ORM/Core para PostgreSQL
- **psycopg2-binary** — driver PostgreSQL
- **ijson** — parser incremental de JSON, usado por `ArbovirosesClient.iter_casos()` para
  processar os anos de dengue de alto volume em lotes sem carregar o array inteiro na memória
- **python-dotenv** — gerenciamento de variáveis de ambiente


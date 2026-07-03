# Mapeamento de Fontes IBGE/SIDRA usadas em `main.py` × Preenchimento da Camada Ouro

Levantamento de todas as tabelas SIDRA/IBGE registradas em `build_ingestors()`/`CENSO_BLOCKS`
(main.py), cruzadas ao vivo com a API de metadados do IBGE
(`https://servicodados.ibge.gov.br/api/v3/agregados/{tabela}/metadados`) e com o estado real do
banco (`bronze`/`prata`/`ouro`) nesta máquina, em 2026-07-03. Não é uma leitura estática do
código — todo código/variável/classificação abaixo foi conferido contra a resposta atual da API,
e toda contagem de linhas/colunas foi consultada direto no Postgres.

**Resposta direta à pergunta "vai ser possível preencher tudo do ouro?": não, hoje não — há 3
problemas concretos (não hipotéticos, já observados no seu banco) detalhados nas seções 2 e 3.**

---

## 1. Tabelas SIDRA/IBGE usadas, por bloco

Legenda de status: 🟢 presente no bronze do banco atual | 🔴 ausente do bronze | ⚠️ presente mas
com conteúdo incorreto (ver seção 2.2).

### 1.1 Bloco `censo_socioeconomico` (8 tabelas, todas presentes)

| Tabela bronze | Cód. SIDRA | Variável/Classificação usada | Confere c/ metadados? | Status |
|---|---|---|---|---|
| censo_taxa_analfabetismo | 10135 | sem classificação (taxa única, sem quebra) | ✓ var10267 existe | 🟢 |
| censo_renda_percapita_classes | 10296 | `classificacao=c386/all` (pivot) | ✓ c386 existe | 🟢 |
| censo_renda_percapita_valor | 10295 | `prata_variavel_codigo=13431` | ✓ var13431 existe | 🟢 |
| censo_renda_trabalho | 10289 | `prata_variavel_codigo=13536` | ✓ var13536 existe | 🟢 |
| censo_forca_trabalho_idade | 6580 | `classificacao=c629/all` (pivot) | ✓ c629 existe | 🟢 |
| censo_forca_trabalho_instrucao | 9517 | `classificacao=c629/all` (pivot) | ✓ c629 existe, mas ver nota¹ | 🟢 |
| censo_situacao_ocupacao | 10253 | `classificacao=c12085/all` (pivot) | ✓ c12085 existe | 🟢 |
| censo_nivel_ocupacao | 10268 | `prata_variavel_codigo=675` | ✓ var675 existe | 🟢 |

¹ **Nota (menor, não crítica):** a tabela 9517 também tem a dimensão `c1568` (Nível de
instrução) — que dá nome à tabela (`..._instrucao`) — mas `classificacao` só pede `c629/all`, a
mesma dimensão pivotada em `censo_forca_trabalho_idade` (tabela 6580). Resultado: o nível de
instrução nunca é de fato quebrado por categoria (fica "Total" implícito), então
`censo_forca_trabalho_instrucao` acaba pivotando a mesma dimensão que `..._idade`, só que a
partir de uma tabela-fonte diferente — não é um erro que quebra o pipeline, mas o nome sugere um
corte por escolaridade que não existe nos dados hoje.

### 1.2 Bloco `censo_demografico_urbano` (11 tabelas, 9 presentes, 2 ausentes)

| Tabela bronze | Cód. SIDRA | Variável/Classificação usada | Confere c/ metadados? | Status |
|---|---|---|---|---|
| censo_densidade_populacional | 4714 | `prata_variavel_codigo=614` | ✓ | 🟢 |
| censo_populacao_residente | 4714 | `prata_variavel_codigo=93` | ✓ | 🟢 |
| censo_densidade_domiciliar | 4712 | `prata_variavel_codigo=5930` | ✓ | 🟢 |
| censo_moradores_por_dormitorio | 9933 | `classificacao=c1975/all` | ✓ | 🟢 |
| censo_populacao_urbana_rural | 9923 | `classificacao=c1/all` | ✓ | 🟢 |
| censo_migracao_uf_anterior | 10159 | `classificacao=c2083/all` | ✓ | 🟢 |
| censo_migracao_municipio | 10160 | sem classificação | ✓ | 🟢 |
| censo_migracao_pais | 10161 | sem classificação | ✓ | 🟢 |
| censo_deslocamento_retorno | 10329 | `classificacao=c2087/all` | ✓ | 🟢 |
| censo_deslocamento_tempo | 10331 | `classificacao=c537/all` | ✓ (código válido) | 🔴 **ausente do bronze** |
| censo_deslocamento_transporte | 10332 | `classificacao=c2088/all` | ✓ (código válido) | 🔴 **ausente do bronze** |

### 1.3 Bloco `censo_infra_saneamento` (9 tabelas, 7 presentes, 2 ausentes)

| Tabela bronze | Cód. SIDRA | Variável/Classificação usada | Confere c/ metadados? | Status |
|---|---|---|---|---|
| censo_esgotamento_domicilios | 6805 | `classificacao=c11558/all` | ✓ | 🟢 |
| censo_esgotamento_moradores | 7555 | `classificacao=c11558/all` | ✓ | 🟢 |
| censo_coleta_lixo_domicilios | 6892 | `classificacao=c67/all` | ✓ | 🟢 |
| censo_coleta_lixo_moradores | 9541 | `classificacao=c67/all` | ✓ | 🟢 |
| censo_agua_rede_domicilios | 6803 | `classificacao=c1821/all` | ✓ (código válido) | 🔴 **ausente do bronze** |
| censo_agua_canalizacao_domicilios | 6804 | `classificacao=c301/all/c1817/all` | ✓ | 🟢 |
| censo_agua_rede_moradores | 6894 | `classificacao=c1821/all` | ✓ (código válido) | 🔴 **ausente do bronze** |
| censo_agua_canalizacao_moradores | 6909 | `classificacao=c301/all/c1817/all` | ✓ | 🟢 |
| censo_estabelecimentos_entorno | 10051 | `classificacao=c3/all` | ✓ | 🟢 |

### 1.4 Tabelas legadas (sem equivalente Censo 2022) — `CENSO_LEGACY_SOURCES`

| Tabela bronze | Cód. SIDRA | Variável usada | O que a tabela SIDRA *realmente* é | Status |
|---|---|---|---|---|
| bronze_pib | 5938 | `variavel=37` | "PIB a preços correntes" — confere ✓ | 🟢 correto |
| ~~saude_mortalidade_infantil~~ | ~~2612~~ | — | ~~"Nascidos vivos, ocorridos no ano..."~~ | ✅ **removido do pipeline** (ver seção 2.2) |
| ~~saude_esperanca_vida~~ | ~~3175~~ | — | ~~"População residente, por cor ou raça..." (Censo 2010)~~ | ✅ **removido do pipeline** (ver seção 2.2) |

Ver seção 2.2 para a confirmação com dados reais já ingeridos no seu banco.

### 1.5 IBGE REST (fora do fluxo de consolidação do ouro)

`estados` e `municipios` (via `/localidades/estados` e `/localidades/municipios`) são
ingeridos como prata 1:1 (dual_layer), mas **não entram em `ouro.perfil_socioeconomico_municipal`**
— `build_gold_perfil_municipal()` só usa os 3 blocos do Censo + `CENSO_LEGACY_SOURCES`; o nome do
município já vem de cada fonte censitária (`_reduce_source` inclui `municipio_codigo`+`municipio`).

---

## 2. `ouro.perfil_socioeconomico_municipal`

Estado real no seu banco agora: **191 colunas, 5.570 municípios** (já construída e populada).

### 2.1 O que falta (dado ainda não coletado)

As 4 tabelas 🔴 acima (censo_deslocamento_tempo, censo_deslocamento_transporte,
censo_agua_rede_domicilios, censo_agua_rede_moradores) nunca foram ingeridas neste banco — os
códigos SIDRA são válidos (confirmado ao vivo), então isso se resolve rodando o fluxo completo
(ou registrando só esses 4 ingestores) — não é um problema de disponibilidade de dado, só de
execução pendente.

### 2.2 Bug confirmado e corrigido: 2 colunas com conteúdo errado

**Status: resolvido.** `saude_mortalidade_infantil` e `saude_esperanca_vida` foram removidas de
`CENSO_LEGACY_SOURCES` e de `build_ingestors()` em `main.py` — não entram mais em
`ouro.perfil_socioeconomico_municipal`. As tabelas antigas continuam em `bronze`/`prata` até
serem limpas à parte (ação destrutiva, fora do escopo desse fix de código — ver conversa). O
relato abaixo é o diagnóstico original que motivou a remoção.

Puxei as primeiras linhas reais de `prata.saude_mortalidade_infantil` e `prata.saude_esperanca_vida`
no seu banco para confirmar, e o problema era real:

```
saude_mortalidade_infantil → variavel_codigo=218, variavel="Nascidos vivos ocorridos no ano",
                              ano=2024, valor=286 (Alta Floresta D'Oeste-RO)

saude_esperanca_vida       → variavel_codigo=93, variavel="População residente",
                              ano=2010, valor=24392 (Alta Floresta D'Oeste-RO)
```

Ou seja: a coluna `taxa_de_mortalidade_infantil` no ouro hoje contém **contagem de nascidos
vivos** (não uma taxa, não é sobre mortalidade), e `esperanca_de_vida_ao_nascer` contém
**população total do Censo 2010** (não uma expectativa de vida em anos). Isso acontece porque
nenhum dos dois `SIDRAIngestor` passa `variavel=` explicitamente — cai no default `"allxp"`
(todas as variáveis não-percentuais), e por coincidência cada uma dessas duas tabelas SIDRA só
tem *uma* variável não-percentual, então o pipeline roda sem erro e sem warning, só que
preenchendo um valor completamente diferente do nome da coluna.

As tabelas 2612 ("Nascidos vivos...") e 3175 ("População residente por cor/raça...") nunca
tiveram, em nenhum momento, uma variável de mortalidade infantil ou esperança de vida — os
códigos SIDRA registrados em `main.py` estão simplesmente errados para o que a coluna se propõe a
representar.

**Consequência:** essas 2 colunas do ouro (de 191) sempre vão "preencher" — não vão dar erro nem
ficar nulas — mas o valor nunca vai corresponder ao nome da coluna até os códigos SIDRA serem
corrigidos. Uma busca rápida no catálogo de agregados do IBGE não trouxe candidatos óbvios por
nome ("esperança"/"mortalidade infantil") no nível município — esperança de vida ao nascer e
mortalidade infantil por município tendem a não estar disponíveis via SIDRA (IBGE costuma
publicar tábuas de mortalidade só até nível UF; mortalidade infantil por município geralmente vem
do Ministério da Saúde/DATASUS, não do IBGE) — no mesmo padrão do que
`Mapeamento_Variaveis_Dados_Agregados.md` já marca como ❌ para PIB per capita/IDH. Decisão
tomada: remover as 2 colunas do pipeline em vez de manter os códigos errados (feito).

---

## 3. `ouro.indicadores_arboviroses_municipio`

**Estado real no seu banco agora: a tabela não existe** (`ouro` só tem
`perfil_socioeconomico_municipal`). Dois problemas concretos impedem a construção hoje:

### 3.1 `prata.arboviroses_dengue` existe mas está vazia (0 linhas)

```
bronze.arboviroses_dengue      → 19.729.636 linhas (2016-2026, todos os anos)
bronze.arboviroses_chikungunya →  2.408.776 linhas
bronze.arboviroses_zika        →    553.665 linhas
prata.arboviroses_dengue       →          0 linhas  ← tabela existe, mas vazia
prata.arboviroses_chikungunya  → não existe
prata.arboviroses_zika         → não existe
```

`build_prata_arboviroses()` (pipeline/transform.py) faz `pd.read_sql_query()` (materializa tudo
em memória) e grava via `replace_dataframe()`, que insere com `to_sql(chunksize=1000)` — nenhum
dos dois é streaming. Isso é exatamente o problema que o `ArbovirosesIngestor.run()` foi
redesenhado para evitar na ingestão do bronze (`iter_casos()` + `copy_dataframe()`/COPY, ver
CLAUDE.md) — mas a consolidação prata/ouro em `transform.py` não herdou essa solução. Para
19,7M linhas de dengue, isso tende a estourar memória e/ou ser extremamente lento (chunksize=1000
via INSERT, não COPY, para quase 20 milhões de linhas). A tabela vazia no seu banco é consistente
com uma execução anterior que não completou.

Chikungunya (2,4M linhas) e zika (554k linhas) são bem menores — mais prováveis de completar com
o código atual, mas ainda lentas (chunksize=1000 = milhares de round-trips ao Postgres).

### 3.2 Sem resiliência por doença — uma tabela prata faltando derruba a tabela ouro inteira

Testei ao vivo (leitura, sem gravar nada) chamar `_aggregate_arboviroses(engine, "chikungunya")`
com a prata ainda ausente:

```
NoSuchTableError: prata.arboviroses_chikungunya
```

Diferente de `build_prata_block()`/`build_gold_perfil_municipal()` (Censo 2022), que capturam
`ValueError` por fonte e seguem com o que está disponível (fix aplicado nesta sessão),
`build_gold_indicadores_arboviroses()` **não tem essa granularidade**: `_aggregate_arboviroses()`
roda para as 3 doenças em sequência sem try/except individual, e a primeira ausente derruba a
função inteira — só é pega pelo `except Exception` genérico em `_build_gold_arboviroses()`, que
falha a tabela `ouro.indicadores_arboviroses_municipio` **por completo**, mesmo que 2 das 3
doenças estivessem prontas. Hoje, mesmo que dengue não existisse, chikungunya/zika sozinhas já
não bastam para gerar nenhuma linha de ouro.

### 3.3 O que a tabela conteria, quando construída com sucesso

Uma linha por `(municipio_codigo, ano)`. Por doença presente (`dengue_`/`chikungunya_`/`zika_`
como prefixo):

| Coluna | Origem |
|---|---|
| `{doenca}_casos_notificados` | `COUNT(*)` — toda notificação, confirmada ou não |
| `{doenca}_casos_confirmados` | `COUNT(*) FILTER (WHERE caso_confirmado)` — `classi_fin` decodificado via `_CLASSI_FIN_CONFIRMADO` |
| `{doenca}_obitos` | óbitos pelo agravo, **entre os confirmados** |
| `{doenca}_autoctones` | casos autóctones (`tpautocto="1"`), entre os confirmados |
| `{doenca}_hospitalizacoes` | só dengue/chikungunya (zika não tem `hospitaliz`) |
| `{doenca}_casos_graves` | só dengue/chikungunya, via colunas `alrm_*`/`grav_*` |
| `{doenca}_sorotipo_predominante` | só dengue (chikungunya tem a coluna mas sempre vazia) |
| `{doenca}_taxa_confirmacao`, `_taxa_letalidade`, `_pct_autoctone`, `_taxa_hospitalizacao`, `_pct_casos_graves` | razões derivadas, denominador = confirmados |
| `{doenca}_incidencia_por_100k` | confirmados / população 2022 (de `ouro.perfil_socioeconomico_municipal`) × 100.000 |

A lógica de decodificação (`_CLASSI_FIN_CONFIRMADO`, filtro de numeradores por
`caso_confirmado`) já foi corrigida e validada nesta sessão contra o Dicionário de Dados oficial
do SINAN — não é motivo de preocupação. O que falta é puramente a execução (3.1) e a robustez do
pipeline de consolidação (3.2).

---

## 4. Resumo — o que precisa acontecer para o ouro ficar completo

1. Rodar (ou re-registrar) os 4 `SIDRAIngestor` ausentes do Censo 2022 → completa
   `perfil_socioeconomico_municipal` estruturalmente. **Pendente** — código já correto, só falta
   executar a ingestão.
2. ~~Corrigir os códigos SIDRA de `saude_mortalidade_infantil` (2612) e `saude_esperanca_vida`
   (3175), ou remover essas 2 colunas do ouro~~ — **feito**: as 2 fontes foram removidas de
   `main.py` (`CENSO_LEGACY_SOURCES` e `build_ingestors()`); ver seção 2.2. Tabelas antigas em
   `bronze`/`prata` continuam no banco até serem limpas à parte.
3. Tornar `build_prata_arboviroses()`/`build_gold_indicadores_arboviroses()` streaming (mesmo
   padrão de `iter_casos()`/COPY já usado na ingestão) para dengue não travar em memória/tempo.
   **Pendente**.
4. Adicionar resiliência por doença em `build_gold_indicadores_arboviroses()` (mesmo padrão
   try/except já aplicado ao Censo 2022), para que 1 doença faltando não impeça as outras 2.
   **Pendente**.

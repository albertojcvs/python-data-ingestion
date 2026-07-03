# Mapeamento de Tabelas — Bronze / Prata / Ouro

Documento de referência gerado a partir do estado atual de `main.py` (`build_ingestors()`,
`CENSO_BLOCKS`, `CENSO_LEGACY_SOURCES`) e `pipeline/transform.py`. Arboviroses (prata/ouro)
está implementado e validado com dados reais (dengue/chikungunya/zika, 2020) — ver seção 2.3.

## 1. Tabelas bronze em uso

| Tabela bronze | Fonte | Nível | Grão | dual_layer |
|---|---|---|---|---|
| `estados` | IBGE REST `/localidades/estados` | Brasil | 1 linha por UF | Sim |
| `municipios` | IBGE REST `/localidades/municipios` | Brasil | 1 linha por município | Sim |
| `censo_taxa_analfabetismo` | SIDRA 10135 | n6 | 1 linha por município | Não |
| `censo_renda_percapita_classes` | SIDRA 10296 (c386/all) | n6 | 1 linha por (município, classe de renda) | Não |
| `censo_renda_percapita_valor` | SIDRA 10295 | n6 | 1 linha por município | Não |
| `censo_renda_trabalho` | SIDRA 10289 | n6 | 1 linha por município | Não |
| `censo_forca_trabalho_idade` | SIDRA 6580 (c629/all) | n6 | 1 linha por (município, condição de ocupação) | Não |
| `censo_forca_trabalho_instrucao` | SIDRA 9517 (c629/all) | n6 | 1 linha por (município, condição de ocupação) | Não |
| `censo_situacao_ocupacao` | SIDRA 10253 (c12085/all) | n6 | 1 linha por (município, situação de ocupação) | Não |
| `censo_nivel_ocupacao` | SIDRA 10268 | n6 | 1 linha por município | Não |
| `censo_densidade_populacional` | SIDRA 4714 | n6 | 1 linha por município | Não |
| `censo_populacao_residente` | SIDRA 4714 (mesma tabela, outra variável) | n6 | 1 linha por município | Não |
| `censo_densidade_domiciliar` | SIDRA 4712 | n6 | 1 linha por município | Não |
| `censo_moradores_por_dormitorio` | SIDRA 9933 (c1975/all) | n6 | 1 linha por (município, faixa de moradores/dormitório) | Não |
| `censo_populacao_urbana_rural` | SIDRA 9923 (c1/all) | n6 | 1 linha por (município, situação do domicílio) | Não |
| `censo_migracao_uf_anterior` | SIDRA 10159 (c2083/all) | n6 | 1 linha por (município, UF de residência anterior) | Não |
| `censo_migracao_municipio` | SIDRA 10160 | n6 | 1 linha por município | Não |
| `censo_migracao_pais` | SIDRA 10161 | n6 | 1 linha por município | Não |
| `censo_deslocamento_retorno` | SIDRA 10329 (c2087/all) | n6 | 1 linha por (município, frequência de retorno) | Não |
| `censo_deslocamento_tempo` | SIDRA 10331 (c537/all) | n6 | 1 linha por (município, faixa de tempo) | Não |
| `censo_deslocamento_transporte` | SIDRA 10332 (c2088/all) | n6 | 1 linha por (município, meio de transporte) | Não |
| `censo_esgotamento_domicilios` | SIDRA 6805 (c11558/all) | n6 | 1 linha por (município, tipo de esgotamento) | Não |
| `censo_esgotamento_moradores` | SIDRA 7555 (c11558/all) | n6 | 1 linha por (município, tipo de esgotamento) | Não |
| `censo_coleta_lixo_domicilios` | SIDRA 6892 (c67/all) | n6 | 1 linha por (município, destino do lixo) | Não |
| `censo_coleta_lixo_moradores` | SIDRA 9541 (c67/all) | n6 | 1 linha por (município, destino do lixo) | Não |
| `censo_agua_rede_domicilios` | SIDRA 6803 (c1821/all) | n6 | 1 linha por (município, forma de abastecimento) | Não |
| `censo_agua_canalizacao_domicilios` | SIDRA 6804 (c301/all/c1817/all) | n6 | 1 linha por (município, abastecimento × canalização) | Não |
| `censo_agua_rede_moradores` | SIDRA 6894 (c1821/all) | n6 | 1 linha por (município, forma de abastecimento) | Não |
| `censo_agua_canalizacao_moradores` | SIDRA 6909 (c301/all/c1817/all) | n6 | 1 linha por (município, abastecimento × canalização) | Não |
| `censo_estabelecimentos_entorno` | SIDRA 10051 (c3/all) | n6 | 1 linha por (município, espécie de estabelecimento) | Não |
| `bronze_pib` | SIDRA 5938 (variável 37) | n6 | 1 linha por município | Sim |
| `arboviroses_dengue` | SINAN/S3, 1 ZIP por ano (2016-2026) | Brasil | 1 linha por notificação | Não |
| `arboviroses_chikungunya` | SINAN/S3, 1 ZIP por ano (2016-2026) | Brasil | 1 linha por notificação | Não |
| `arboviroses_zika` | SINAN/S3, 1 ZIP por ano (2016-2026) | Brasil | 1 linha por notificação | Não |

## 2. Bronze → Prata

### 2.1 Tabelas 1:1 (`dual_layer=True` — mesma extração grava bronze bruto + prata normalizada)

| Tabela prata | Bronze de origem | Transformação |
|---|---|---|
| `prata.estados` | `bronze.estados` | `normalize_columns()` + colunas de auditoria |
| `prata.municipios` | `bronze.municipios` | `normalize_columns()` + colunas de auditoria |
| `prata.bronze_pib` | `bronze.bronze_pib` | `normalize_columns()` + colunas de auditoria |

### 2.2 Blocos do Censo 2022 (28 tabelas bronze → 3 tabelas prata, por `pipeline/transform.py:build_prata_block`)

Cada bloco: 1 linha por município. Fontes sem quebra de categoria viram 1 coluna (nome = rótulo
da variável, slugificado); fontes com `classificacao` são pivotadas — 1 coluna por categoria.

**`prata.censo_socioeconomico`** ← `censo_taxa_analfabetismo`, `censo_renda_percapita_classes`
(pivotada, 12 col.), `censo_renda_percapita_valor`, `censo_renda_trabalho`,
`censo_forca_trabalho_idade` (pivotada, 5 col.), `censo_forca_trabalho_instrucao` (pivotada, 5
col.), `censo_situacao_ocupacao` (pivotada, 3 col.), `censo_nivel_ocupacao`.

**`prata.censo_demografico_urbano`** ← `censo_densidade_populacional`,
`censo_populacao_residente`, `censo_densidade_domiciliar`, `censo_moradores_por_dormitorio`
(pivotada, 5 col.), `censo_populacao_urbana_rural` (pivotada, 3 col.),
`censo_migracao_uf_anterior` (pivotada, 31 col.), `censo_migracao_municipio`,
`censo_migracao_pais`, `censo_deslocamento_retorno` (pivotada, 3 col.), `censo_deslocamento_tempo`
(pivotada, 8 col.), `censo_deslocamento_transporte` (pivotada, 15 col.).

**`prata.censo_infra_saneamento`** ← `censo_esgotamento_domicilios` (pivotada, 10 col.),
`censo_esgotamento_moradores` (pivotada, 10 col.), `censo_coleta_lixo_domicilios` (pivotada, 8
col.), `censo_coleta_lixo_moradores` (pivotada, 8 col.), `censo_agua_rede_domicilios` (pivotada,
18 col.), `censo_agua_canalizacao_domicilios` (pivotada, 36 col.), `censo_agua_rede_moradores`
(pivotada, 18 col.), `censo_agua_canalizacao_moradores` (pivotada, 36 col.),
`censo_estabelecimentos_entorno` (pivotada, 4 col.).

### 2.3 Arboviroses (3 tabelas bronze → 3 tabelas prata, 1 por doença, mesmo grão — 1 linha por caso)

`build_prata_arboviroses()` lê o bronze com um `SELECT` reduzido (não a tabela inteira — bronze
tem 1 linha por notificação, ~1,5 milhão só para dengue/2020) e existência-checa cada coluna, já
que zika não tem `ano_nasc` (nem em 2020, apesar de aparecer no exemplo de
[formatos.txt](formatos.txt) de um registro de 2026 — o schema varia por ano) nem os campos
clínicos/laboratoriais de dengue/chikungunya.

| Coluna prata | Origem (bronze) | Tratamento | Disponível em |
|---|---|---|---|
| `nu_ano`, `dt_notific`, `sem_not`, `dt_sin_pri` | idem (mesmo nome) | mantidas como texto | dengue, chik, zika (`ano_nasc` ausente em ambos os anos testados) |
| `municipio_codigo` | `id_mn_resi` (residência) | renomeada | dengue, chik, zika |
| `sg_uf` | `sg_uf` | mantida | dengue, chik, zika |
| `sexo` | `cs_sexo` | decodificada (M/F/Ignorado) | dengue, chik, zika |
| `cs_raca`, `cs_gestant` | idem | mantidas como código bruto | dengue, chik, zika |
| `classi_fin` / `caso_confirmado` | `classi_fin` | código bruto + booleano derivado — **ver nota sobre CLASSI_FIN abaixo** | dengue, chik, zika |
| `evolucao` / `obito` | `evolucao` | código bruto + booleano derivado (`obito`=True só para `evolucao="2"`, óbito pelo agravo — exclui óbito por outras causas) | dengue, chik, zika |
| `hospitalizado` | `hospitaliz` | booleano derivado | dengue, chik (**ausente em zika**) |
| `autoctone` | `tpautocto` | booleano derivado | dengue, chik, zika |
| `caso_grave` | `alrm_*`/`grav_*` (qualquer código "1") | booleano derivado | dengue, chik (**ausente em zika**) |
| `sorotipo` | `sorotipo` | código bruto mantido | **só dengue** — a coluna existe estruturalmente em chikungunya também, mas vem 100% em branco nos dados reais (confirmado ao vivo), então é descartada para chik |

> **Nota — CLASSI_FIN é compartilhado entre dengue e chikungunya, com significados diferentes.**
> Confirmado contra o Dicionário de Dados oficial do SINAN
> (`portalsinan.saude.gov.br/images/documentos/Agravos/Dengue/DIC_DADOS_ONLINE.pdf`) e a
> distribuição real dos códigos: `5`=Descartado e `8`=Inconclusivo valem para as duas doenças;
> `10`=Dengue, `11`=Dengue c/ sinais de alarme, `12`=Dengue grave só fazem sentido para dengue;
> `13`=Chikungunya só para chikungunya. `caso_confirmado` = `classi_fin` ∈ `{10,11,12}` para
> dengue e ∈ `{13}` para chikungunya — **uma primeira versão deste código tinha `5` (na
> verdade Descartado) marcado como confirmado para as duas doenças**, corrigido após validação.
> Zika tem ficha própria; `caso_confirmado` = `classi_fin="1"`, inferido pela distribuição real
> dos dados (maior contagem em `"2"`, consistente com `2`=Descartado).

## 3. Prata → Ouro

| Tabela ouro | Prata de origem | Transformação |
|---|---|---|
| `ouro.perfil_socioeconomico_municipal` | `prata.censo_socioeconomico` + `prata.censo_demografico_urbano` + `prata.censo_infra_saneamento` + `prata.bronze_pib` | outer join em `municipio_codigo` (`pipeline/transform.py:build_gold_perfil_municipal`) — 1 linha por município |
| `ouro.indicadores_arboviroses_municipio` | `prata.arboviroses_dengue` + `prata.arboviroses_chikungunya` + `prata.arboviroses_zika` + `ouro.perfil_socioeconomico_municipal` (só para população) | agregação SQL `GROUP BY municipio_codigo, nu_ano` por doença (pushed para o Postgres, não pandas — bronze/prata de arbovirose são grandes demais para agrupar em memória), depois outer join entre as 3 + junção com população para `incidencia_por_100k` — 1 linha por (município, ano) |

### 3.1 Colunas de `ouro.indicadores_arboviroses_municipio`

Cada indicador é replicado 3× com prefixo por doença (`dengue_*`, `chikungunya_*`, `zika_*`);
chaves não prefixadas: `municipio_codigo`, `ano`. **Todo numerador abaixo (óbitos, autóctones,
hospitalizações, casos graves) é filtrado por `WHERE caso_confirmado AND ...`, igual ao
denominador das taxas** — sem esse filtro, um caso hospitalizado mas descartado (por exemplo)
contaria no numerador de `taxa_hospitalizacao` sem contar no denominador (`casos_confirmados`),
o que gerava taxas impossíveis (>1, ou `inf` quando `casos_confirmados=0`) — bug real encontrado
e corrigido durante a validação com os dados de 2020.

| Coluna (prefixada) | Cálculo | Disponível para |
|---|---|---|
| `{doenca}_casos_notificados` | `COUNT(*)` | dengue, chik, zika |
| `{doenca}_casos_confirmados` | `COUNT(*) WHERE caso_confirmado` | dengue, chik, zika |
| `{doenca}_taxa_confirmacao` | confirmados / notificados | dengue, chik, zika |
| `{doenca}_obitos` | `COUNT(*) WHERE caso_confirmado AND obito` | dengue, chik, zika |
| `{doenca}_taxa_letalidade` | óbitos / confirmados | dengue, chik, zika |
| `{doenca}_hospitalizacoes` | `COUNT(*) WHERE caso_confirmado AND hospitalizado` | dengue, chik (NULL em zika) |
| `{doenca}_taxa_hospitalizacao` | hospitalizações / confirmados | dengue, chik (NULL em zika) |
| `{doenca}_pct_autoctone` | autóctones (confirmados) / confirmados | dengue, chik, zika |
| `{doenca}_pct_casos_graves` | casos graves (confirmados) / confirmados | dengue, chik (NULL em zika) |
| `{doenca}_sorotipo_predominante` | moda de `sorotipo` entre confirmados com sorotipo conhecido | só dengue |
| `{doenca}_incidencia_por_100k` | confirmados / `censo_populacao_residente` × 100.000 | dengue, chik, zika |

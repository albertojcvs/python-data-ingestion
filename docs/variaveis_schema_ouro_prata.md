# Variáveis finais dos schemas prata e ouro

Este arquivo resume as colunas finais derivadas a partir de [main.py](../main.py) e [pipeline/transform.py](../pipeline/transform.py).

Observação sobre tipos: o pipeline persiste a maior parte das colunas como texto no PostgreSQL; as colunas derivadas por razão/cálculo e os indicadores agregados aparecem como numéricas, e alguns campos epidemiológicos são booleanos.

## Passo a passo da pipeline

1. O processo começa em [main.py](../main.py), onde o logging é configurado e o pre-flight valida a infraestrutura.
2. O pre-flight cria o banco, testa a conexão e garante a existência dos schemas `bronze`, `prata` e `ouro`.
3. O usuário escolhe o ponto de partida da execução:
	- `completo`: roda a ingestão e depois as consolidações.
	- `prata`: pula a ingestão e reconstrói prata e ouro a partir do bronze já existente.
	- `ouro`: pula ingestão e prata, reconstruindo apenas o ouro a partir da prata já pronta.
4. No modo `completo`, [build_ingestors()](../main.py) registra todos os ingestores do projeto.
5. Os ingestores de IBGE e SIDRA extraem os dados das APIs externas e gravam as tabelas brutas em `bronze`.
6. Para fontes com `dual_layer=True`, a ingestão também grava a versão normalizada 1:1 em `prata`.
7. As tabelas do Censo 2022 são registradas como bronze bruto e depois consolidadas por bloco em três tabelas prata: `censo_socioeconomico`, `censo_demografico_urbano` e `censo_infra_saneamento`.
8. Ainda no fluxo de Censo, essas três tabelas prata são combinadas com a tabela legada de PIB para formar `ouro.perfil_socioeconomico_municipal`.
9. As tabelas de arboviroses são ingeridas por doença e por ano, com processamento em lotes para manter o uso de memória controlado.
10. Depois, o bronze de arboviroses é reduzido para as tabelas prata `arboviroses_dengue`, `arboviroses_chikungunya` e `arboviroses_zika`, mantendo apenas colunas epidemiologicamente relevantes e os campos decodificados.
11. Na etapa final, as tabelas prata de arboviroses são agregadas por município e ano para gerar `ouro.indicadores_arboviroses_municipio`.
12. Por fim, a pipeline gera um relatório ASCII com o resultado de cada etapa executada e retorna um código de saída indicando sucesso total, falha no pre-flight ou sucesso parcial.

## Linhagem dos dados prata e ouro

Esta seção detalha de onde cada campo vem e qual transformação acontece até ele virar uma coluna final nas camadas prata e ouro.

### prata.censo_socioeconomico

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | Bronze das quatro fontes do bloco | Chave municipal usada para o merge entre as fontes. |
| municipio | Bronze das quatro fontes do bloco | Nome do município, preservado para referência humana. |
| taxa_de_analfabetismo | bronze.censo_taxa_analfabetismo | Valor único da SIDRA 10135. |
| renda_domiciliar_per_capita | bronze.censo_renda_percapita_valor | Valor único da SIDRA 10295, com `prata_variavel_codigo=13431`. |
| taxa_desemprego | bronze.censo_forca_trabalho_idade | Calculada como força de trabalho desocupada dividido por força de trabalho total. |
| pct_renda_ate_quarto_sm | bronze.censo_renda_percapita_classes | Casos na categoria até 1/4 de salário mínimo dividido pelo total. |
| pct_sem_rendimento | bronze.censo_renda_percapita_classes | Casos na categoria sem rendimento dividido pelo total. |

### prata.censo_demografico_urbano

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | Bronze das três fontes do bloco | Chave municipal usada para o merge entre as fontes. |
| municipio | Bronze das três fontes do bloco | Nome do município, preservado para referência humana. |
| densidade_demografica | bronze.censo_densidade_populacional | Valor único da SIDRA 4714, variável 614. |
| populacao_residente | bronze.censo_populacao_residente | Valor único da SIDRA 4714, variável 93. |
| media_de_moradores_por_domicilio | bronze.censo_densidade_domiciliar | Valor único da SIDRA 4712, variável 5930. |
| pct_domicilios_adensados | bronze.censo_moradores_por_dormitorio | Proporção das categorias com mais de 2 moradores por dormitório sobre o total. |
| pct_populacao_urbana | bronze.censo_populacao_urbana_rural | Proporção da categoria urbana sobre o total. |

### prata.censo_infra_saneamento

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | Bronze das três fontes do bloco | Chave municipal usada para o merge entre as fontes. |
| municipio | Bronze das três fontes do bloco | Nome do município, preservado para referência humana. |
| pct_esgoto_inadequado | bronze.censo_esgotamento_moradores | 1 menos a proporção da categoria considerada adequada. |
| pct_sem_coleta_lixo | bronze.censo_coleta_lixo_moradores | 1 menos a proporção de domicílios com lixo coletado. |
| pct_sem_agua_rede_geral | bronze.censo_agua_rede_moradores | 1 menos a proporção da categoria com ligação e uso principal da rede geral. |

### prata.arboviroses_dengue

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | bronze.arboviroses_dengue | Renomeado a partir de `id_mn_resi`. |
| nu_ano | bronze.arboviroses_dengue | Ano da notificação mantido como texto. |
| dt_notific | bronze.arboviroses_dengue | Data de notificação mantida como texto. |
| sem_not | bronze.arboviroses_dengue | Semana epidemiológica mantida como texto. |
| dt_sin_pri | bronze.arboviroses_dengue | Data de início dos sintomas mantida como texto. |
| sg_uf | bronze.arboviroses_dengue | Sigla da UF mantida como texto. |
| cs_sexo | bronze.arboviroses_dengue | Código original do sexo. |
| sexo | bronze.arboviroses_dengue | Decodificado de `cs_sexo` para rótulo textual. |
| ano_nasc | bronze.arboviroses_dengue | Ano de nascimento mantido como texto. |
| cs_raca | bronze.arboviroses_dengue | Código original de raça/cor. |
| cs_gestant | bronze.arboviroses_dengue | Código original de gestação. |
| classi_fin | bronze.arboviroses_dengue | Classificação final original. |
| evolucao | bronze.arboviroses_dengue | Evolução final original. |
| tpautocto | bronze.arboviroses_dengue | Código original de autoctonia. |
| autoctone | bronze.arboviroses_dengue | Verdadeiro quando `tpautocto` está no conjunto de códigos autóctones. |
| obito | bronze.arboviroses_dengue | Verdadeiro quando `evolucao` indica óbito pelo agravo. |
| caso_confirmado | bronze.arboviroses_dengue | Verdadeiro quando `classi_fin` está nos códigos confirmados para dengue. |
| hospitaliz | bronze.arboviroses_dengue | Campo bruto de hospitalização. |
| hospitalizado | bronze.arboviroses_dengue | Verdadeiro quando `hospitaliz` indica sim. |
| sorotipo | bronze.arboviroses_dengue | Sorotipo informado na ficha. |
| caso_grave | bronze.arboviroses_dengue | Verdadeiro quando qualquer campo de alarme/gravidade vale 1. |

### prata.arboviroses_chikungunya

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | bronze.arboviroses_chikungunya | Renomeado a partir de `id_mn_resi`. |
| nu_ano | bronze.arboviroses_chikungunya | Ano da notificação mantido como texto. |
| dt_notific | bronze.arboviroses_chikungunya | Data de notificação mantida como texto. |
| sem_not | bronze.arboviroses_chikungunya | Semana epidemiológica mantida como texto. |
| dt_sin_pri | bronze.arboviroses_chikungunya | Data de início dos sintomas mantida como texto. |
| sg_uf | bronze.arboviroses_chikungunya | Sigla da UF mantida como texto. |
| cs_sexo | bronze.arboviroses_chikungunya | Código original do sexo. |
| sexo | bronze.arboviroses_chikungunya | Decodificado de `cs_sexo` para rótulo textual. |
| ano_nasc | bronze.arboviroses_chikungunya | Ano de nascimento mantido como texto. |
| cs_raca | bronze.arboviroses_chikungunya | Código original de raça/cor. |
| cs_gestant | bronze.arboviroses_chikungunya | Código original de gestação. |
| classi_fin | bronze.arboviroses_chikungunya | Classificação final original. |
| evolucao | bronze.arboviroses_chikungunya | Evolução final original. |
| tpautocto | bronze.arboviroses_chikungunya | Código original de autoctonia. |
| autoctone | bronze.arboviroses_chikungunya | Verdadeiro quando `tpautocto` está no conjunto de códigos autóctones. |
| obito | bronze.arboviroses_chikungunya | Verdadeiro quando `evolucao` indica óbito pelo agravo. |
| caso_confirmado | bronze.arboviroses_chikungunya | Verdadeiro quando `classi_fin` está nos códigos confirmados para chikungunya. |
| hospitaliz | bronze.arboviroses_chikungunya | Campo bruto de hospitalização. |
| hospitalizado | bronze.arboviroses_chikungunya | Verdadeiro quando `hospitaliz` indica sim. |
| caso_grave | bronze.arboviroses_chikungunya | Verdadeiro quando qualquer campo de alarme/gravidade vale 1. |

### prata.arboviroses_zika

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | bronze.arboviroses_zika | Renomeado a partir de `id_mn_resi`. |
| nu_ano | bronze.arboviroses_zika | Ano da notificação mantido como texto. |
| dt_notific | bronze.arboviroses_zika | Data de notificação mantida como texto. |
| sem_not | bronze.arboviroses_zika | Semana epidemiológica mantida como texto. |
| dt_sin_pri | bronze.arboviroses_zika | Data de início dos sintomas mantida como texto. |
| sg_uf | bronze.arboviroses_zika | Sigla da UF mantida como texto. |
| cs_sexo | bronze.arboviroses_zika | Código original do sexo. |
| sexo | bronze.arboviroses_zika | Decodificado de `cs_sexo` para rótulo textual. |
| ano_nasc | bronze.arboviroses_zika | Ano de nascimento mantido como texto. |
| cs_raca | bronze.arboviroses_zika | Código original de raça/cor. |
| cs_gestant | bronze.arboviroses_zika | Código original de gestação. |
| classi_fin | bronze.arboviroses_zika | Classificação final original. |
| evolucao | bronze.arboviroses_zika | Evolução final original. |
| tpautocto | bronze.arboviroses_zika | Código original de autoctonia. |
| autoctone | bronze.arboviroses_zika | Verdadeiro quando `tpautocto` está no conjunto de códigos autóctones. |
| obito | bronze.arboviroses_zika | Verdadeiro quando `evolucao` indica óbito pelo agravo. |
| caso_confirmado | bronze.arboviroses_zika | Verdadeiro quando `classi_fin` está nos códigos confirmados para zika. |

### ouro.perfil_socioeconomico_municipal

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | prata.censo_socioeconomico, prata.censo_demografico_urbano, prata.censo_infra_saneamento e prata.bronze_pib | Junção por município com prioridade de código IBGE final. |
| municipio | Mesmo conjunto de tabelas prata | Nome do município herdado dos blocos pratas. |
| taxa_de_analfabetismo | prata.censo_socioeconomico | Coluna já consolidada do bloco socioeconômico. |
| renda_domiciliar_per_capita | prata.censo_socioeconomico | Coluna já consolidada do bloco socioeconômico. |
| taxa_desemprego | prata.censo_socioeconomico | Coluna derivada no bloco socioeconômico. |
| pct_renda_ate_quarto_sm | prata.censo_socioeconomico | Coluna derivada no bloco socioeconômico. |
| pct_sem_rendimento | prata.censo_socioeconomico | Coluna derivada no bloco socioeconômico. |
| densidade_demografica | prata.censo_demografico_urbano | Coluna já consolidada do bloco demográfico urbano. |
| populacao_residente | prata.censo_demografico_urbano | Coluna já consolidada do bloco demográfico urbano. |
| media_de_moradores_por_domicilio | prata.censo_demografico_urbano | Coluna já consolidada do bloco demográfico urbano. |
| pct_domicilios_adensados | prata.censo_demografico_urbano | Coluna derivada no bloco demográfico urbano. |
| pct_populacao_urbana | prata.censo_demografico_urbano | Coluna derivada no bloco demográfico urbano. |
| pct_esgoto_inadequado | prata.censo_infra_saneamento | Coluna derivada no bloco de saneamento. |
| pct_sem_coleta_lixo | prata.censo_infra_saneamento | Coluna derivada no bloco de saneamento. |
| pct_sem_agua_rede_geral | prata.censo_infra_saneamento | Coluna derivada no bloco de saneamento. |
| pib_per_capita | prata.bronze_pib + prata.censo_demografico_urbano | `PIB a preços correntes` em mil reais dividido por população residente e convertido para reais por habitante. |

### ouro.indicadores_arboviroses_municipio

| Coluna | Origem | Cálculo / regra |
|---|---|---|
| municipio_codigo | prata.arboviroses_dengue, prata.arboviroses_chikungunya, prata.arboviroses_zika | Chave municipal agregada por município e ano. |
| ano | prata.arboviroses_dengue, prata.arboviroses_chikungunya, prata.arboviroses_zika | Ano da notificação agregado por município. |
| dengue_casos_notificados | prata.arboviroses_dengue | `COUNT(*)` por município e ano. |
| dengue_casos_confirmados | prata.arboviroses_dengue | `COUNT(*) FILTER (WHERE caso_confirmado)` por município e ano. |
| dengue_obitos | prata.arboviroses_dengue | `COUNT(*) FILTER (WHERE caso_confirmado AND obito)` por município e ano. |
| dengue_autoctones | prata.arboviroses_dengue | `COUNT(*) FILTER (WHERE caso_confirmado AND autoctone)` por município e ano. |
| dengue_hospitalizacoes | prata.arboviroses_dengue | `COUNT(*) FILTER (WHERE caso_confirmado AND hospitalizado)` por município e ano. |
| dengue_casos_graves | prata.arboviroses_dengue | `COUNT(*) FILTER (WHERE caso_confirmado AND caso_grave)` por município e ano. |
| dengue_sorotipo_predominante | prata.arboviroses_dengue | Moda de `sorotipo` entre os registros válidos. |
| dengue_taxa_confirmacao | prata.arboviroses_dengue | Casos confirmados divididos por casos notificados. |
| dengue_taxa_letalidade | prata.arboviroses_dengue | Óbitos divididos por casos confirmados. |
| dengue_pct_autoctone | prata.arboviroses_dengue | Casos autóctones divididos por casos confirmados. |
| dengue_taxa_hospitalizacao | prata.arboviroses_dengue | Hospitalizações divididas por casos confirmados. |
| dengue_pct_casos_graves | prata.arboviroses_dengue | Casos graves divididos por casos confirmados. |
| dengue_incidencia_por_100k | prata.arboviroses_dengue + ouro.perfil_socioeconomico_municipal | Casos confirmados divididos pela população e multiplicados por 100 mil. |
| chikungunya_casos_notificados | prata.arboviroses_chikungunya | `COUNT(*)` por município e ano. |
| chikungunya_casos_confirmados | prata.arboviroses_chikungunya | `COUNT(*) FILTER (WHERE caso_confirmado)` por município e ano. |
| chikungunya_obitos | prata.arboviroses_chikungunya | `COUNT(*) FILTER (WHERE caso_confirmado AND obito)` por município e ano. |
| chikungunya_autoctones | prata.arboviroses_chikungunya | `COUNT(*) FILTER (WHERE caso_confirmado AND autoctone)` por município e ano. |
| chikungunya_hospitalizacoes | prata.arboviroses_chikungunya | `COUNT(*) FILTER (WHERE caso_confirmado AND hospitalizado)` por município e ano. |
| chikungunya_casos_graves | prata.arboviroses_chikungunya | `COUNT(*) FILTER (WHERE caso_confirmado AND caso_grave)` por município e ano. |
| chikungunya_taxa_confirmacao | prata.arboviroses_chikungunya | Casos confirmados divididos por casos notificados. |
| chikungunya_taxa_letalidade | prata.arboviroses_chikungunya | Óbitos divididos por casos confirmados. |
| chikungunya_pct_autoctone | prata.arboviroses_chikungunya | Casos autóctones divididos por casos confirmados. |
| chikungunya_taxa_hospitalizacao | prata.arboviroses_chikungunya | Hospitalizações divididas por casos confirmados. |
| chikungunya_pct_casos_graves | prata.arboviroses_chikungunya | Casos graves divididos por casos confirmados. |
| chikungunya_incidencia_por_100k | prata.arboviroses_chikungunya + ouro.perfil_socioeconomico_municipal | Casos confirmados divididos pela população e multiplicados por 100 mil. |
| zika_casos_notificados | prata.arboviroses_zika | `COUNT(*)` por município e ano. |
| zika_casos_confirmados | prata.arboviroses_zika | `COUNT(*) FILTER (WHERE caso_confirmado)` por município e ano. |
| zika_obitos | prata.arboviroses_zika | `COUNT(*) FILTER (WHERE caso_confirmado AND obito)` por município e ano. |
| zika_autoctones | prata.arboviroses_zika | `COUNT(*) FILTER (WHERE caso_confirmado AND autoctone)` por município e ano. |
| zika_taxa_confirmacao | prata.arboviroses_zika | Casos confirmados divididos por casos notificados. |
| zika_taxa_letalidade | prata.arboviroses_zika | Óbitos divididos por casos confirmados. |
| zika_pct_autoctone | prata.arboviroses_zika | Casos autóctones divididos por casos confirmados. |
| zika_incidencia_por_100k | prata.arboviroses_zika + ouro.perfil_socioeconomico_municipal | Casos confirmados divididos pela população e multiplicados por 100 mil. |

## Schema prata

### prata.censo_socioeconomico

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código IBGE do município. |
| municipio | texto | Nome do município. |
| taxa_de_analfabetismo | texto | Taxa de analfabetismo. |
| renda_domiciliar_per_capita | texto | Renda domiciliar per capita. |
| taxa_desemprego | numérico | Proporção de desocupados na força de trabalho. |
| pct_renda_ate_quarto_sm | numérico | Proporção da população com renda domiciliar per capita até 1/4 de salário mínimo. |
| pct_sem_rendimento | numérico | Proporção sem rendimento. |

### prata.censo_demografico_urbano

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código IBGE do município. |
| municipio | texto | Nome do município. |
| densidade_demografica | texto | Densidade demográfica. |
| populacao_residente | texto | População residente. |
| media_de_moradores_por_domicilio | texto | Média de moradores por domicílio. |
| pct_domicilios_adensados | numérico | Fração de domicílios com mais de 2 moradores por dormitório. |
| pct_populacao_urbana | numérico | Fração da população em situação urbana. |

### prata.censo_infra_saneamento

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código IBGE do município. |
| municipio | texto | Nome do município. |
| pct_esgoto_inadequado | numérico | Fração sem esgotamento adequado. |
| pct_sem_coleta_lixo | numérico | Fração sem coleta de lixo. |
| pct_sem_agua_rede_geral | numérico | Fração sem ligação/uso da rede geral de água como forma principal. |

### prata.arboviroses_dengue

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código do município de residência. |
| nu_ano | texto | Ano da notificação. |
| dt_notific | texto | Data de notificação. |
| sem_not | texto | Semana epidemiológica da notificação. |
| dt_sin_pri | texto | Data de início dos sintomas. |
| sg_uf | texto | Sigla da UF. |
| cs_sexo | texto | Código do sexo da ficha original. |
| sexo | texto | Sexo decodificado. |
| ano_nasc | texto | Ano de nascimento. |
| cs_raca | texto | Código de raça/cor. |
| cs_gestant | texto | Código de gestação. |
| classi_fin | texto | Classificação final do caso. |
| evolucao | texto | Evolução do caso. |
| tpautocto | texto | Código de autoctonia. |
| autoctone | booleano | Flag de caso autóctone. |
| obito | booleano | Flag de óbito derivada de evolucao. |
| caso_confirmado | booleano | Flag de caso confirmado derivada de classi_fin. |
| hospitaliz | texto | Campo bruto de hospitalização. |
| hospitalizado | booleano | Flag de hospitalização. |
| sorotipo | texto | Sorotipo informado. |
| caso_grave | booleano | Flag derivada dos campos de alarme/gravidade. |

### prata.arboviroses_chikungunya

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código do município de residência. |
| nu_ano | texto | Ano da notificação. |
| dt_notific | texto | Data de notificação. |
| sem_not | texto | Semana epidemiológica da notificação. |
| dt_sin_pri | texto | Data de início dos sintomas. |
| sg_uf | texto | Sigla da UF. |
| cs_sexo | texto | Código do sexo da ficha original. |
| sexo | texto | Sexo decodificado. |
| ano_nasc | texto | Ano de nascimento. |
| cs_raca | texto | Código de raça/cor. |
| cs_gestant | texto | Código de gestação. |
| classi_fin | texto | Classificação final do caso. |
| evolucao | texto | Evolução do caso. |
| tpautocto | texto | Código de autoctonia. |
| autoctone | booleano | Flag de caso autóctone. |
| obito | booleano | Flag de óbito derivada de evolucao. |
| caso_confirmado | booleano | Flag de caso confirmado derivada de classi_fin. |
| hospitaliz | texto | Campo bruto de hospitalização. |
| hospitalizado | booleano | Flag de hospitalização. |
| caso_grave | booleano | Flag derivada dos campos de alarme/gravidade. |

### prata.arboviroses_zika

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código do município de residência. |
| nu_ano | texto | Ano da notificação. |
| dt_notific | texto | Data de notificação. |
| sem_not | texto | Semana epidemiológica da notificação. |
| dt_sin_pri | texto | Data de início dos sintomas. |
| sg_uf | texto | Sigla da UF. |
| cs_sexo | texto | Código do sexo da ficha original. |
| sexo | texto | Sexo decodificado. |
| ano_nasc | texto | Ano de nascimento. |
| cs_raca | texto | Código de raça/cor. |
| cs_gestant | texto | Código de gestação. |
| classi_fin | texto | Classificação final do caso. |
| evolucao | texto | Evolução do caso. |
| tpautocto | texto | Código de autoctonia. |
| autoctone | booleano | Flag de caso autóctone. |
| obito | booleano | Flag de óbito derivada de evolucao. |
| caso_confirmado | booleano | Flag de caso confirmado derivada de classi_fin. |

## Schema ouro

### ouro.perfil_socioeconomico_municipal

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código IBGE do município. |
| municipio | texto | Nome do município. |
| taxa_de_analfabetismo | texto | Taxa de analfabetismo. |
| renda_domiciliar_per_capita | texto | Renda domiciliar per capita. |
| taxa_desemprego | numérico | Proporção de desocupados na força de trabalho. |
| pct_renda_ate_quarto_sm | numérico | Proporção com renda domiciliar per capita até 1/4 de salário mínimo. |
| pct_sem_rendimento | numérico | Proporção sem rendimento. |
| densidade_demografica | texto | Densidade demográfica. |
| populacao_residente | texto | População residente. |
| media_de_moradores_por_domicilio | texto | Média de moradores por domicílio. |
| pct_domicilios_adensados | numérico | Fração de domicílios adensados. |
| pct_populacao_urbana | numérico | Fração da população urbana. |
| pct_esgoto_inadequado | numérico | Fração sem esgotamento adequado. |
| pct_sem_coleta_lixo | numérico | Fração sem coleta de lixo. |
| pct_sem_agua_rede_geral | numérico | Fração sem rede geral de água como forma principal. |
| pib_per_capita | numérico | PIB per capita calculado a partir do PIB corrente e da população residente. |

Observação: `pib_a_precos_correntes` entra apenas como coluna intermediária da consolidação e é removida do resultado final.

### ouro.indicadores_arboviroses_municipio

| Coluna | Tipo | Descrição |
|---|---|---|
| municipio_codigo | texto | Código do município. |
| ano | texto | Ano da consolidação município × ano. |
| dengue_casos_notificados | numérico | Total de casos notificados de dengue. |
| dengue_casos_confirmados | numérico | Casos confirmados de dengue. |
| dengue_obitos | numérico | Óbitos por dengue entre os confirmados. |
| dengue_autoctones | numérico | Casos autóctones de dengue entre os confirmados. |
| dengue_hospitalizacoes | numérico | Hospitalizações por dengue entre os confirmados. |
| dengue_casos_graves | numérico | Casos graves de dengue entre os confirmados. |
| dengue_sorotipo_predominante | texto | Sorotipo predominante entre os casos válidos. |
| dengue_taxa_confirmacao | numérico | Casos confirmados / casos notificados. |
| dengue_taxa_letalidade | numérico | Óbitos / casos confirmados. |
| dengue_pct_autoctone | numérico | Casos autóctones / casos confirmados. |
| dengue_taxa_hospitalizacao | numérico | Hospitalizações / casos confirmados. |
| dengue_pct_casos_graves | numérico | Casos graves / casos confirmados. |
| dengue_incidencia_por_100k | numérico | Incidência por 100 mil habitantes. |
| chikungunya_casos_notificados | numérico | Total de casos notificados de chikungunya. |
| chikungunya_casos_confirmados | numérico | Casos confirmados de chikungunya. |
| chikungunya_obitos | numérico | Óbitos por chikungunya entre os confirmados. |
| chikungunya_autoctones | numérico | Casos autóctones de chikungunya entre os confirmados. |
| chikungunya_hospitalizacoes | numérico | Hospitalizações por chikungunya entre os confirmados. |
| chikungunya_casos_graves | numérico | Casos graves de chikungunya entre os confirmados. |
| chikungunya_taxa_confirmacao | numérico | Casos confirmados / casos notificados. |
| chikungunya_taxa_letalidade | numérico | Óbitos / casos confirmados. |
| chikungunya_pct_autoctone | numérico | Casos autóctones / casos confirmados. |
| chikungunya_taxa_hospitalizacao | numérico | Hospitalizações / casos confirmados. |
| chikungunya_pct_casos_graves | numérico | Casos graves / casos confirmados. |
| chikungunya_incidencia_por_100k | numérico | Incidência por 100 mil habitantes. |
| zika_casos_notificados | numérico | Total de casos notificados de zika. |
| zika_casos_confirmados | numérico | Casos confirmados de zika. |
| zika_obitos | numérico | Óbitos por zika entre os confirmados. |
| zika_autoctones | numérico | Casos autóctones de zika entre os confirmados. |
| zika_taxa_confirmacao | numérico | Casos confirmados / casos notificados. |
| zika_taxa_letalidade | numérico | Óbitos / casos confirmados. |
| zika_pct_autoctone | numérico | Casos autóctones / casos confirmados. |
| zika_incidencia_por_100k | numérico | Incidência por 100 mil habitantes. |

## Nota

Se você quiser, eu também posso transformar isso em uma versão mais compacta, só com as colunas finais do ouro, ou em um formato de dicionário de dados para o README.
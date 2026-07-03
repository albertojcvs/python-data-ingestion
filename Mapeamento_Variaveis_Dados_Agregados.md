# Mapeamento de Variáveis Epidemiológicas x Tabelas de Dados Agregados

Este documento cruza as variáveis descritas no PDF "Dados Socioeconômicos" (organizadas em blocos epidemiológicos) com as tabelas de dados agregados disponíveis no arquivo `dado_agregados.txt`, que corresponde ao catálogo de tabelas do **Censo Demográfico 2022 (IBGE/SIDRA)**.

**Legenda:**
- ✅ Disponível — existe tabela direta no catálogo
- ⚠️ Parcial — existe informação relacionada, mas requer cálculo/derivação ou é apenas um proxy
- ❌ Não disponível — não consta no catálogo de tabelas do Censo

---

## 1. Bloco Socioeconômico

| Variável | Status | Tabela(s) correspondente(s) |
|---|---|---|
| PIB per capita | ❌ Não disponível | Não existe no catálogo (é dado de Contas Regionais, não do Censo) |
| Taxa de analfabetismo | ✅ Disponível | 10135 – Taxa de analfabetismo das pessoas de 15+ por grupo de idade, cor/raça, sexo e deficiência; 9543/8181 – Taxa de alfabetização (inverso) |
| Índice de pobreza | ⚠️ Parcial | Pode ser aproximado via classes de rendimento domiciliar per capita (10296, 10295) — não é um índice pronto |
| IDH | ❌ Não disponível | Índice sintético (PNUD), não consta no Censo |
| Renda domiciliar per capita | ✅ Disponível | 10295/10296 – Valor/classes de rendimento domiciliar per capita; 10289 – Rendimento nominal mensal de todos os trabalhos |
| Taxa de desemprego | ⚠️ Parcial | Derivável de 245/246/229/232 – "condição em relação à força de trabalho e condição de ocupação" (não vem como taxa pronta) |

---

## 2. Bloco Demográfico/Urbano

| Variável | Status | Tabela(s) correspondente(s) |
|---|---|---|
| Densidade populacional | ✅ Disponível | 4714 – População Residente, Área territorial e Densidade demográfica |
| Densidade domiciliar | ✅ Disponível | 4712 – Domicílios, Moradores e Média de moradores por domicílio; 9933/9934 – moradores por dormitório |
| Grau de urbanização | ⚠️ Parcial | 9923/10211 – População residente por situação do domicílio (urbano/rural) — precisa calcular a razão |
| Mobilidade populacional | ⚠️ Parcial | 10159/10160/10161 – migração (residência anterior); 10329–10338 – deslocamento casa-trabalho (proxy de mobilidade, não é fluxo espacial completo) |
| Tamanho populacional | ✅ Disponível | 4714, 631 e outras tabelas de "população residente" |

---

## 3. Bloco Infraestrutura/Saneamento

| Variável | Status | Tabela(s) correspondente(s) |
|---|---|---|
| Cobertura de esgotamento sanitário | ✅ Disponível | 6805, 7555 e outras – "tipo de esgotamento sanitário" |
| Coleta de lixo | ✅ Disponível | 6892, 9541 – "destino do lixo"; 10055 – % de cobertura de coleta |
| Abastecimento de água | ✅ Disponível | 6803, 6804, 6894, 6909 – ligação à rede/canalização/forma de abastecimento |
| Acesso à saúde | ⚠️ Parcial | 10051 – Estabelecimentos de saúde no entorno (só indica presença física, não cobertura/acesso real) |
| Cobertura da atenção básica | ❌ Não disponível | É dado do CNES/e-SUS/DATASUS, fora do escopo do Censo |

---

## 4. Bloco Ambiental

| Variável | Status | Tabela(s) correspondente(s) |
|---|---|---|
| Temperatura média | ❌ Não disponível | Requer fonte climática (ex: INMET) |
| Precipitação | ❌ Não disponível | Requer fonte climática |
| Umidade | ❌ Não disponível | Requer fonte climática |

---

## Resumo

O arquivo `dado_agregados.txt` é o catálogo de tabelas do **Censo Demográfico 2022 (IBGE)**. Ele cobre bem os blocos **demográfico/urbano** e **infraestrutura/saneamento**, cobre parcialmente o **socioeconômico** (faltam PIB per capita, IDH e um índice de pobreza pronto) e **não cobre nada do bloco ambiental** — temperatura, precipitação e umidade precisarão vir de outra fonte, como INMET, INPE ou bases climáticas municipais.

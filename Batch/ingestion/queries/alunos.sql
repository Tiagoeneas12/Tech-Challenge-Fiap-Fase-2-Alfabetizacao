-- Bronze: cópia fiel da tabela oficial, com todas as colunas e os nomes originais.
-- Fonte: `basedosdados.br_inep_avaliacao_alfabetizacao.alunos` (12 colunas, conferidas no
-- INFORMATION_SCHEMA em 29/12/2026). As colunas são listadas pelo nome, e não com o asterisco,
-- para que uma coluna nova na fonte não entre sem revisão.
-- Colunas técnicas (run_id, ingested_at, source_system, source_table) são acrescentadas no Python.
SELECT
  ano,
  id_municipio,
  id_escola,
  id_aluno,
  caderno,
  serie,
  rede,
  presenca,
  preenchimento_caderno,
  alfabetizado,
  proficiencia,
  peso_aluno
FROM `basedosdados.br_inep_avaliacao_alfabetizacao.alunos`

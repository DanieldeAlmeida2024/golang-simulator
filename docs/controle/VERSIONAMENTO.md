# Histórico documental — Go Simulator

## GO-SIM 1.3.2 · 11/12/2026

- O CI usa checkout 7.0.1 e setup-go 7.1.0, com runtime Node.js 24 para as ações.
- Os jobs seguem instalando o Go definido em `go.mod` e executam testes, `go vet` e compilação com cache de módulos.

## GO-SIM 1.3.1 · 10/12/2026

- Valida os quatro nomes de tópicos Kafka antes de conectar aos serviços. Entrada, frete, simulação e DLQ exigem destinos distintos. Os padrões continuam `route`, `freight`, `simulation` e `route-dlq`.
- O caso GO-U17 cobre os seis pares em uma execução isolada.

## GO-SIM 1.3.0 · 24/11/2026

- Os produtores de frete, simulação e DLQ agora aguardam confirmação Kafka com `RequireAll`.
- O caso GO-U16 verifica a configuração dos três produtores. O [plano de testes](../testes/PLANO_DE_TESTES.md) mantém a homologação com Kafka/Mongo reais como pendência.
- A documentação corrente passa a refletir a DLQ já adicionada no [PR #7](https://github.com/DanieldeAlmeida2024/golang-simulator/pull/7), incluindo a ordem entre publicação e confirmação da origem.

## GO-SIM 1.1.0 · 14/11/2026

- Corrigidos commit prematuro de offsets, perda de erros de publicação e o encerramento do listener após 500 ms.
- Simulação de deslocamento passou a ser sequencial, com um segundo entre pontos.
- MongoDB agora usa contexto e timeout; URI obrigatória no ambiente.
- Adicionados testes Go de domínio/contrato e workflow de compilação e vet.
- Corrigido arredondamento de frete e removido log detalhado de rota com coordenadas.
- **Pendências:** Kafka/Mongo E2E, deduplicação, DLQ e robustez operacional.

## GO-SIM 1.0.0 · 11/11/2026

Inventário e análise estática original, referência `bb46a6831ff6c5586d69c1113c52e9dd6b5348a2`. As limitações daquela versão foram documentadas nos arquivos históricos.

[Projeto](../projeto/ESPECIFICACAO.md) · [UML](../uml/README.md) · [Testes](../testes/PLANO_DE_TESTES.md).

## GO-SIM 1.2.0 · 14/11/2026

- Orçamento de 256 KiB por evento Kafka antes do parse JSON.
- Máximo de 600 coordenadas para rotas novas e recuperadas do MongoDB.
- Validação de coordenadas persistidas antes de publicar o primeiro DriverMoved.
- Rejeição imediata quando o contexto está cancelado.
- Testes unitários GO-U10 a GO-U15 e documentação dos limites.

**Compatibilidade:** rotas ou eventos que excedam os novos limites passam a falhar explicitamente; produtores do sistema de rastreamento devem alinhar tamanho e quantidade de pontos. Continua sendo um simulador de laboratório com semântica de entrega pelo menos uma vez; integrações reais ainda requerem testes dedicados.

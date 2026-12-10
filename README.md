# RelogiosVetoriais_C

## Integrantes
- Cézar Augusto Nascimento Dias
- Gabriel Rodrigues dos Santos

## Etapa 1
Implementação de relógios vetoriais com MPI, no arquivo `Etapa1/rvet.c`.

## Etapa 2
Produtor/Consumidor de relógios vetoriais com uma fila controlada por variáveis de condição, no arquivo `Etapa2/pth_prod_cons.c`.

## Etapa 3
Integração das etapas 1 e 2: relógios vetoriais com MPI em que cada processo tem uma thread receptora, uma central e uma emissora, ligadas por filas de recepção e de envio, no arquivo `Etapa3/etapa3.c`.

## Etapa 4
Snapshot de Chandy/Lamport em cima da Etapa 3, com P0 como iniciador e a thread receptora tratando os marcadores, no arquivo `Etapa4/etapa4.c`.

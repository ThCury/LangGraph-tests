
# Fluxo de conversa entre usuário, PO, Dev e QA

O fluxo abaixo representa a primeira arquitetura proposta para o orquestrador. Os agentes podem trabalhar de forma autônoma dentro de cada etapa, mas as decisões de produto, novas solicitações ao Dev e ações de entrega retornam ao usuário para aprovação.

```mermaid
flowchart TD
    start([Início]) --> userIdea["Usuário apresenta a ideia,<br/>objetivos e restrições"]
    userIdea --> saveThread["Orquestrador cria a thread<br/>e registra o estado inicial"]

    subgraph discovery["1. Descoberta do produto"]
        poResearch["PO pesquisa o domínio<br/>e consulta fontes autorizadas"]
        poDoc["PO produz documento de descoberta:<br/>regras, escopo, dúvidas e referências"]
        discoveryReview{"Usuário aprova<br/>a descoberta?"}
        discoveryFeedback["Usuário informa ajustes<br/>ou responde às dúvidas"]

        poResearch --> poDoc --> discoveryReview
        discoveryReview -- "Não" --> discoveryFeedback --> poResearch
    end

    saveThread --> poResearch

    subgraph planning["2. Planejamento do MVP"]
        shareContext["PO compartilha os requisitos<br/>e critérios de aceite aprovados"]
        devPlan["Dev propõe funcionalidades,<br/>arquitetura e plano técnico"]
        qaPlan["QA levanta riscos,<br/>cenários e estratégia de testes"]
        poConsolidate["PO consolida as propostas<br/>e valida o valor de negócio"]
        planReview{"Usuário aprova<br/>o plano do MVP?"}
        planFeedback["Usuário solicita alterações"]

        shareContext --> devPlan
        shareContext --> qaPlan
        devPlan --> poConsolidate
        qaPlan --> poConsolidate
        poConsolidate --> planReview
        planReview -- "Não" --> planFeedback --> shareContext
    end

    discoveryReview -- "Sim" --> shareContext

    subgraph delivery["3. Implementação e validação"]
        devBuild["Dev implementa em ambiente isolado<br/>e produz código, testes e relatório"]
        automatedTests["Orquestrador executa testes,<br/>lint e verificações automáticas"]
        testsPassed{"Verificações<br/>automáticas passaram?"}
        qaReview["QA verifica o MVP contra<br/>os critérios de aceite"]
        qaPassed{"QA aprovou<br/>o resultado?"}
        feedbackPackage["QA registra problemas e evidências;<br/>PO valida necessidade e impacto"]
        correctionReview{"Usuário aprova enviar<br/>as correções ao Dev?"}
        userCorrection["Usuário ajusta prioridade,<br/>escopo ou orientação"]
        limitsCheck{"Ainda há orçamento<br/>e tentativas disponíveis?"}
        paused["Execução pausada para<br/>replanejamento do usuário"]

        devBuild --> automatedTests --> testsPassed
        testsPassed -- "Sim" --> qaReview --> qaPassed
        testsPassed -- "Não" --> feedbackPackage
        qaPassed -- "Não" --> feedbackPackage
        feedbackPackage --> correctionReview
        correctionReview -- "Não" --> userCorrection --> feedbackPackage
        correctionReview -- "Sim" --> limitsCheck
        limitsCheck -- "Sim" --> devBuild
        limitsCheck -- "Não" --> paused
    end

    planReview -- "Sim" --> devBuild
    paused --> planReview

    subgraph approval["4. Aprovação da entrega"]
        poFinal["PO confirma atendimento<br/>ao objetivo de negócio"]
        qaFinal["QA publica relatório final<br/>e riscos residuais"]
        finalReview{"Usuário aprova<br/>a entrega?"}
        finalFeedback["Usuário define ajustes<br/>para uma nova iteração"]
        releaseReview{"Usuário autoriza<br/>merge ou deploy?"}
        archive["Orquestrador arquiva decisões,<br/>custos, evidências e artefatos"]
        done([Entrega concluída])
        waiting([Entrega aprovada e<br/>aguardando publicação])

        poFinal --> qaFinal --> finalReview
        finalReview -- "Não" --> finalFeedback
        finalReview -- "Sim" --> releaseReview
        releaseReview -- "Sim" --> archive --> done
        releaseReview -- "Não" --> archive --> waiting
    end

    qaPassed -- "Sim" --> poFinal
    finalFeedback --> planReview
```

## Regras representadas

- O usuário é a autoridade final para escopo, correções, entrega e publicação.
- O PO valida o valor de negócio e mantém os requisitos e critérios de aceite.
- O Dev implementa apenas um plano aprovado e trabalha em ambiente isolado.
- O QA avalia o resultado de forma independente e sempre apresenta evidências.
- Nenhuma crítica ou expansão de escopo retorna ao Dev sem conhecimento do usuário.
- O ciclo de correção é interrompido quando atinge o limite de tentativas, tempo, tokens ou custo.
- Aprovar a entrega não significa autorizar automaticamente merge ou deploy.

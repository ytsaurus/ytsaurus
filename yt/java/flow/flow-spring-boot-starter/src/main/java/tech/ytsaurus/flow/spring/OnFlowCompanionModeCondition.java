package tech.ytsaurus.flow.spring;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

/** Matches when the process serves as a worker-hosted or controller-hosted companion. */
public class OnFlowCompanionModeCondition implements Condition {
    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        return FlowRunModeResolver.resolve(context.getEnvironment()).isPresent();
    }
}

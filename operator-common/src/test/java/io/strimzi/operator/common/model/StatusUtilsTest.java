/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.model;

import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.api.kafka.model.common.ConditionBuilder;
import io.strimzi.api.kafka.model.user.KafkaUserStatus;
import io.strimzi.api.kafka.model.user.KafkaUserStatusBuilder;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class StatusUtilsTest {
    private static final Throwable ERROR = new IllegalStateException("broken plugin");

    @Test
    public void testReplaceReadyWithNotReadyKeepsTheRestOfTheStatus() {
        Condition firstWarning = StatusUtils.buildWarningCondition("FirstReason", "First warning");
        Condition secondWarning = StatusUtils.buildWarningCondition("SecondReason", "Second warning");
        KafkaUserStatus status = new KafkaUserStatusBuilder()
                .withObservedGeneration(5L)
                .withUsername("my-user")
                .withConditions(firstWarning, condition("Ready"), secondWarning)
                .build();

        StatusUtils.replaceReadyWithNotReady(status, ERROR);

        assertThat(status.getObservedGeneration(), is(5L));
        assertThat(status.getUsername(), is("my-user"));
        assertThat(status.getConditions().size(), is(3));
        assertThat(status.getConditions().subList(0, 2), is(List.of(firstWarning, secondWarning)));
        assertNotReady(status.getConditions().get(2));
    }

    @Test
    public void testReplaceReadyWithNotReadyReplacesExistingNotReadyCondition() {
        KafkaUserStatus status = new KafkaUserStatusBuilder()
                .withConditions(new ConditionBuilder(condition("NotReady")).withReason("OldReason").withMessage("Old message").build())
                .build();

        StatusUtils.replaceReadyWithNotReady(status, ERROR);

        assertThat(status.getConditions().size(), is(1));
        assertNotReady(status.getConditions().get(0));
    }

    @Test
    public void testReplaceReadyWithNotReadyWithoutConditions() {
        KafkaUserStatus status = new KafkaUserStatus();
        status.setConditions(null);

        StatusUtils.replaceReadyWithNotReady(status, ERROR);

        assertThat(status.getConditions().size(), is(1));
        assertNotReady(status.getConditions().get(0));
    }

    private static Condition condition(String type) {
        return new ConditionBuilder()
                .withType(type)
                .withStatus("True")
                .build();
    }

    private static void assertNotReady(Condition condition) {
        assertThat(condition.getType(), is("NotReady"));
        assertThat(condition.getStatus(), is("True"));
        assertThat(condition.getReason(), is("IllegalStateException"));
        assertThat(condition.getMessage(), is("broken plugin"));
        assertThat(condition.getLastTransitionTime(), is(notNullValue()));
    }
}

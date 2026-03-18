package com.satya.taskqueue.scheduler.kafka;

import com.satya.taskqueue.core.domain.JobPriority;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for {@link JobTopicRouter}.
 *
 * No Spring context needed — the router is a plain Java class.
 */
class JobTopicRouterTest {

    private static final String HIGH_TOPIC   = "task.high";
    private static final String MEDIUM_TOPIC = "task.medium";
    private static final String LOW_TOPIC    = "task.low";

    private JobTopicRouter router;

    @BeforeEach
    void setUp() {
        router = new JobTopicRouter(HIGH_TOPIC, MEDIUM_TOPIC, LOW_TOPIC);
    }

    @Test
    void topicFor_HIGH_returnsHighTopic() {
        assertThat(router.topicFor(JobPriority.HIGH)).isEqualTo(HIGH_TOPIC);
    }

    @Test
    void topicFor_MEDIUM_returnsMediumTopic() {
        assertThat(router.topicFor(JobPriority.MEDIUM)).isEqualTo(MEDIUM_TOPIC);
    }

    @Test
    void topicFor_LOW_returnsLowTopic() {
        assertThat(router.topicFor(JobPriority.LOW)).isEqualTo(LOW_TOPIC);
    }

    /** Ensures every enum constant has a mapping — catches future additions. */
    @ParameterizedTest
    @EnumSource(JobPriority.class)
    void topicFor_allPriorities_returnsNonNullTopic(JobPriority priority) {
        assertThat(router.topicFor(priority)).isNotBlank();
    }

    @Test
    void topicFor_nullPriority_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> router.topicFor(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("null");
    }

    @Test
    void constructor_withCustomTopicNames_usesThoseNames() {
        JobTopicRouter custom = new JobTopicRouter("my.high", "my.med", "my.low");
        assertThat(custom.topicFor(JobPriority.HIGH)).isEqualTo("my.high");
        assertThat(custom.topicFor(JobPriority.MEDIUM)).isEqualTo("my.med");
        assertThat(custom.topicFor(JobPriority.LOW)).isEqualTo("my.low");
    }

    @Test
    void highTopic_andLowTopic_areDistinct() {
        assertThat(router.topicFor(JobPriority.HIGH))
                .isNotEqualTo(router.topicFor(JobPriority.LOW));
    }
}

/*
 * Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
 *
 * Choreo Labs licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.workflow.engine;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

// Workflows and activities the engine tests run through the real SDK.
final class TestWorkflows {
    private TestWorkflows() {
    }

    // Per-test knobs, keyed by workflow id so tests sharing a JVM do not interfere.
    static final Map<String, Integer> FAILURES_BEFORE_SUCCESS = new ConcurrentHashMap<>();
    static final Map<String, Long> FIRST_ATTEMPT_SLEEP_MS = new ConcurrentHashMap<>();
    static final Map<String, AtomicInteger> ATTEMPTS = new ConcurrentHashMap<>();

    @ActivityInterface
    public interface Greetings {
        String hello(String key, String name);
    }

    public static final class GreetingsImpl implements Greetings {
        @Override
        public String hello(String key, String name) {
            int attempt = Activity.getExecutionContext().getInfo().getAttempt();
            ATTEMPTS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
            Long sleep = FIRST_ATTEMPT_SLEEP_MS.get(key);
            if (sleep != null && attempt == 1) {
                try {
                    Thread.sleep(sleep);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            int failures = FAILURES_BEFORE_SUCCESS.getOrDefault(key, 0);
            if (failures < 0) {
                throw ApplicationFailure.newNonRetryableFailure("rejected " + name, "Rejected");
            }
            if (attempt <= failures) {
                throw ApplicationFailure.newFailure("attempt " + attempt + " failed", "Transient");
            }
            return "Hello " + name + " (attempt " + attempt + ")";
        }
    }

    @WorkflowInterface
    public interface Greeter {
        @WorkflowMethod
        String greet(String name);
    }

    // Sleeps on a durable timer, then calls one activity.
    public static final class GreeterImpl implements Greeter {
        @Override
        public String greet(String name) {
            Greetings greetings = Workflow.newActivityStub(Greetings.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(2))
                    .setRetryOptions(RetryOptions.newBuilder()
                            .setInitialInterval(Duration.ofMillis(100))
                            .setMaximumInterval(Duration.ofMillis(500))
                            .build())
                    .build());
            Workflow.sleep(Duration.ofMillis(300));
            return greetings.hello(Workflow.getInfo().getWorkflowId(), name);
        }
    }

    @WorkflowInterface
    public interface FanOut {
        @WorkflowMethod
        List<String> greetAll(List<String> names);
    }

    // Runs activities in parallel; their results arrive while workflow tasks are in flight.
    public static final class FanOutImpl implements FanOut {
        @Override
        public List<String> greetAll(List<String> names) {
            Greetings greetings = Workflow.newActivityStub(Greetings.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(5))
                    .build());
            String key = Workflow.getInfo().getWorkflowId();
            List<Promise<String>> results = new ArrayList<>();
            for (String name : names) {
                results.add(Async.function(greetings::hello, key, name));
            }
            List<String> out = new ArrayList<>();
            for (Promise<String> result : results) {
                out.add(result.get());
            }
            return out;
        }
    }
}

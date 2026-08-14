package com.rmtronics.edr.generator;

import java.util.Random;

/**
 * Identity for the simulated fleet. Ids are <em>derived</em> from the seed and the
 * sensor's index rather than stored, so a 250,000-sensor fleet costs no memory and any
 * shard of the generator can name any sensor without coordinating with the others.
 */
final class Fleet {

    private static final long ROLE_CUSTOMER = 0x1111_1111L;
    private static final long ROLE_SENSOR = 0x2222_2222L;
    private static final long ROLE_VERSION = 0x3333_3333L;

    /** Matches the schema's ^[0-9]+\.[0-9]+\.[0-9]+$; a spread of versions is what a real fleet looks like mid-rollout. */
    private static final String[] SENSOR_VERSIONS = {"7.13.9", "7.14.2", "7.15.0", "7.15.1"};

    private final long seed;
    private final int sensors;
    private final String[] customerIds;

    Fleet(GeneratorConfig config) {
        this.seed = config.seed();
        this.sensors = config.sensors();
        this.customerIds = new String[config.customers()];
        for (int i = 0; i < customerIds.length; i++) {
            customerIds[i] = Uuids.v4(new Random(Uuids.derive(seed, ROLE_CUSTOMER, i)));
        }
    }

    int sensors() {
        return sensors;
    }

    int customers() {
        return customerIds.length;
    }

    String customerId(int index) {
        return customerIds[index];
    }

    /**
     * Round-robin rather than contiguous blocks: planted sequences are strided across the
     * sensor index space, and a block layout would drop every one of them into the same
     * customer. It also makes any prefix of the index space a fair sample of the fleet.
     */
    String customerOfSensor(int sensorIndex) {
        return customerIds[sensorIndex % customerIds.length];
    }

    String sensorId(int sensorIndex) {
        return Uuids.v4(new Random(Uuids.derive(seed, ROLE_SENSOR, sensorIndex)));
    }

    String sensorVersion(int sensorIndex) {
        long draw = Uuids.derive(seed, ROLE_VERSION, sensorIndex) >>> 1;
        return SENSOR_VERSIONS[(int) (draw % SENSOR_VERSIONS.length)];
    }
}

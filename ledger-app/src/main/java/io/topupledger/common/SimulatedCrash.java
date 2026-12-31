package io.topupledger.common;

/**
 * Thrown by an armed fault-injection point. It is an Error on purpose: business code that catches
 * Exception to clean up must not be able to "handle" a crash, exactly like a killed process.
 */
public class SimulatedCrash extends Error {

    private final String point;

    public SimulatedCrash(String point) {
        super("Simulated crash at injection point: " + point);
        this.point = point;
    }

    public String point() {
        return point;
    }
}

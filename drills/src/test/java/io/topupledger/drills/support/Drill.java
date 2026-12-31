package io.topupledger.drills.support;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Metadata of one drill scenario; copied into its JSON result and summary. */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface Drill {

    String milestone();

    /** Stable scenario id, also used as the result file name. */
    String scenario();

    String title();

    /** Named fault-injection point or channel scenario used; "none" if the drill needs none. */
    String injectionPoint() default "none";
}

package org.jesus;

/**
 * A simple Flink POJO: public class, public no-arg constructor, and public getters/setters,
 * so Flink can serialize it efficiently with its PojoSerializer.
 */
public class Person {

    private String name;
    private int age;

    /** Required by Flink for POJO serialization. */
    public Person() {}

    public Person(String name, int age) {
        this.name = name;
        this.age = age;
    }

    /** Returns true if the person is older than 18 (an 18-year-old is not counted). */
    public boolean isAdult() {
        boolean isAdult = age > 18;
        return isAdult;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public int getAge() {
        return age;
    }

    public void setAge(int age) {
        this.age = age;
    }

    @Override
    public String toString() {
        return "Person{name='" + name + "', age=" + age + "}";
    }
}

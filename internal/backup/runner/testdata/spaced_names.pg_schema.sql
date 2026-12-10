--
-- PostgreSQL database dump
--

\restrict swmaYCfc1dGwn9EO21bhluKALP8Y4UmByilTo7EYP4ELYkgIiCE6oGNPuFFSfat

-- Dumped from database version 17.11 (Debian 17.11-1.pgdg13+2)
-- Dumped by pg_dump version 17.11 (Debian 17.11-1.pgdg13+2)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: f(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.f() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN RETURN NEW; END$$;


ALTER FUNCTION public.f() OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: order; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public."order" (
    id integer NOT NULL,
    v text
);


ALTER TABLE public."order" OWNER TO postgres;

--
-- Name: TABLE "order"; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON TABLE public."order" IS 'orders';


--
-- Name: order items; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public."order items" (
    id integer NOT NULL,
    order_id integer,
    v text
);


ALTER TABLE public."order items" OWNER TO postgres;

--
-- Name: TABLE "order items"; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON TABLE public."order items" IS 'items';


--
-- Name: COLUMN "order items".v; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON COLUMN public."order items".v IS 'col';


--
-- Name: order items_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public."order items_id_seq"
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public."order items_id_seq" OWNER TO postgres;

--
-- Name: order items_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public."order items_id_seq" OWNED BY public."order items".id;


--
-- Name: order_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.order_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.order_id_seq OWNER TO postgres;

--
-- Name: order_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public.order_id_seq OWNED BY public."order".id;


--
-- Name: order id; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."order" ALTER COLUMN id SET DEFAULT nextval('public.order_id_seq'::regclass);


--
-- Name: order items id; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."order items" ALTER COLUMN id SET DEFAULT nextval('public."order items_id_seq"'::regclass);


--
-- Name: order items order items_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."order items"
    ADD CONSTRAINT "order items_pkey" PRIMARY KEY (id);


--
-- Name: CONSTRAINT "order items_pkey" ON "order items"; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON CONSTRAINT "order items_pkey" ON public."order items" IS 'pk';


--
-- Name: order order_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."order"
    ADD CONSTRAINT order_pkey PRIMARY KEY (id);


--
-- Name: order items_v_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX "order items_v_idx" ON public."order items" USING btree (v);


--
-- Name: order_v_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX order_v_idx ON public."order" USING btree (v);


--
-- Name: order items trg x; Type: TRIGGER; Schema: public; Owner: postgres
--

CREATE TRIGGER "trg x" BEFORE INSERT ON public."order items" FOR EACH ROW EXECUTE FUNCTION public.f();


--
-- Name: order items order items_order_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."order items"
    ADD CONSTRAINT "order items_order_id_fkey" FOREIGN KEY (order_id) REFERENCES public."order"(id);


--
-- Name: order items; Type: ROW SECURITY; Schema: public; Owner: postgres
--

ALTER TABLE public."order items" ENABLE ROW LEVEL SECURITY;

--
-- Name: order items p one; Type: POLICY; Schema: public; Owner: postgres
--

CREATE POLICY "p one" ON public."order items" USING (true);


--
-- Name: TABLE "order"; Type: ACL; Schema: public; Owner: postgres
--

GRANT SELECT ON TABLE public."order" TO reader;


--
-- Name: TABLE "order items"; Type: ACL; Schema: public; Owner: postgres
--

GRANT SELECT ON TABLE public."order items" TO reader;


--
-- Name: COLUMN "order items".v; Type: ACL; Schema: public; Owner: postgres
--

GRANT SELECT(v) ON TABLE public."order items" TO reader;


--
-- Name: SEQUENCE "order items_id_seq"; Type: ACL; Schema: public; Owner: postgres
--

GRANT USAGE ON SEQUENCE public."order items_id_seq" TO reader;


--
-- PostgreSQL database dump complete
--

\unrestrict swmaYCfc1dGwn9EO21bhluKALP8Y4UmByilTo7EYP4ELYkgIiCE6oGNPuFFSfat

